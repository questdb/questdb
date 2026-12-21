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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.codegen.ProjectionFactoryGenerator;
import io.questdb.griffin.codegen.ProjectionScope;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.functions.window.AbstractWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.FollowingRowsFrame;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.StorageOrderProof;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.firstUnstable;
import static io.questdb.griffin.batch.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.PlanRules.isIndexedLatestBy;
import static io.questdb.griffin.batch.PlanRules.isSerial;
import static io.questdb.griffin.batch.PlanRules.readsSubquery;
import static io.questdb.griffin.batch.PlanRules.uniqueName;

/**
 * Lowers the single-input plans of a chain into operators for {@link BatchPlanGenerator}.
 */
final class BatchOperatorLowering {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchOperatorLowering(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * Whether top-k candidates can drop rows of the sort under {@code limit}, which constant bounds that keep more than
     * they hold rule out, see {@link BatchTopKCandidates#dropsRows}.
     */
    private static boolean canPrefilter(LimitPlan limit) {
        if (!(limit.getLo() instanceof ConstantExpression lo) || limit.getHi() != null && !(limit.getHi() instanceof ConstantExpression)) {
            return true;
        }
        final LimitBounds.Values values = new LimitBounds.Values();
        try {
            values.of(LogicalPlans.limitValue(lo), limit.getHi() == null ? 0 : LogicalPlans.limitValue((ConstantExpression) limit.getHi()),
                    limit.getHi() != null, limit.getPosition());
        } catch (SqlException e) {
            // the open fails with this error
            return false;
        }
        return BatchTopKCandidates.dropsRows(values.getLimit());
    }

    static boolean isElided(ProjectPlan project, RecordMetadata base) {
        final int baseTimestampIndex = base.getTimestampIndex();
        return PhysicalProperties.isPassThroughProjection(project, base, LogicalPlans.projectedTimestampIndex(project, baseTimestampIndex), baseTimestampIndex);
    }

    private static boolean sortUsesFrameRowId(SortPlan sort, @Nullable ScanPlan scan) {
        if (scan == null || !sort.requiresSort()
                || scan.getScanDirection() != SortDirection.DESCENDING && scan.getIndexOrder() != IndexOrder.KEY && scan.getIndexDirection() != SortDirection.DESCENDING) {
            return false;
        }
        LogicalPlan input = sort.getChild();
        while (input instanceof FilterPlan || input instanceof ProjectPlan project && firstUnstable(project.getExpressions()) == null
                || input instanceof LimitPlan || input instanceof SortPlan inner && !inner.requiresSort()) {
            input = input.inputAt(0);
        }
        return input == scan && (scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES || isIndexRead(scan.getAccessPath()));
    }

    static boolean stagesWindowWaits(WindowPlan plan) {
        return !canResumeWindow(plan) || BatchWindowCompiler.canStageStreamingWait(plan);
    }

    static boolean canResumeWindow(WindowPlan plan) {
        boolean waits = false;
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            if (FollowingRowsFrame.isFollowingRows(spec.getFramingMode(), spec.getRowsLo(), spec.getRowsHi(), spec.getExclusionKind())) {
                return windowWaits(plan) && BatchWindowCompiler.canResumeFollowingOrdinalInputs(plan);
            }
            if (SqlExecutionRequirements.requiresLiveWalProgress(call)) {
                if (!(call.getOverload().getFactory() instanceof AbstractWindowFunctionFactory.ResumableArguments)) {
                    return false;
                }
                waits = true;
            } else if (windowPartitionReadsWal(call, spec)) {
                if (!(call.getOverload().getFactory() instanceof AbstractWindowFunctionFactory)) {
                    return false;
                }
                waits = true;
            }
        }
        return waits;
    }

    /**
     * Pre-evaluates an expression that waits and that the window computes for each row, and settles one fixed for the
     * execution, unless it reads a sub-query.
     */
    private static void preEvaluateWait(BoundExpression expression, PreEvaluation stage) throws SqlException {
        if (SqlExecutionRequirements.requiresLiveWalProgress(expression)) {
            if (PreEvaluation.isComputed(expression)) {
                stage.add(expression);
            } else if (BatchOpen.canSuspend(expression, null)) {
                stage.settle(expression);
            }
        }
    }

    static boolean windowWaits(WindowPlan plan) {
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            if (windowReadsWal(plan.getFunctions().getQuick(i), plan.getSpecs().getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    static boolean windowReadsWal(FunctionExpression call, WindowSpec spec) {
        return SqlExecutionRequirements.requiresLiveWalProgress(call) || windowPartitionReadsWal(call, spec);
    }

    private static boolean windowPartitionReadsWal(FunctionExpression call, WindowSpec spec) {
        final ObjList<BoundExpression> keys = BatchWindowCompiler.partitionInputs(call, spec);
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (SqlExecutionRequirements.requiresLiveWalProgress(keys.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable IntHashSet windowInputColumns(WindowPlan plan, int timestampIndex) {
        final OutputSchema input = plan.getChild().getOutput();
        final IntHashSet columns = new IntHashSet();
        if (timestampIndex >= 0) {
            columns.add(timestampIndex);
        }
        final ExpressionVisitor visitor = expression -> {
            if (expression instanceof CursorExpression) {
                return TreeWalk.STOP;
            }
            if (expression instanceof ColumnExpression column) {
                columns.add(input.getColumnIndexById(column.getColumnId()));
            }
            return TreeWalk.CONTINUE;
        };
        for (int i = 0; i < plan.getFunctions().size(); i++) {
            if (!plan.getFunctions().getQuick(i).walk(visitor)) {
                return null;
            }
            final WindowSpec spec = plan.getSpecs().getQuick(i);
            for (int j = 0; j < spec.getPartitionBy().size(); j++) {
                if (!spec.getPartitionBy().getQuick(j).walk(visitor)) {
                    return null;
                }
            }
            for (int j = 0; j < spec.getOrderByColumnIds().size(); j++) {
                columns.add(input.getColumnIndexById(spec.getOrderByColumnIds().getQuick(j)));
            }
        }
        return columns.contains(-1) ? null : columns;
    }

    private static int windowPartitionColumn(WindowPlan plan, RecordMetadata metadata) {
        final ObjList<WindowSpec> specs = plan.getSpecs();
        for (int i = 0, n = specs.size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            if (ColumnType.isArray(call.getDataType()) || ColumnType.isSymbol(call.getDataType())
                    || isSerial(call.getArguments()) || isSerial(specs.getQuick(i).getPartitionBy())) {
                return -1;
            }
        }
        for (int i = 0; i < metadata.getColumnCount(); i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i)) && !metadata.isSymbolTableStatic(i)) {
                return -1;
            }
        }
        final OutputSchema input = plan.getChild().getOutput();
        for (int i = 0, n = specs.getQuick(0).getPartitionBy().size(); i < n; i++) {
            if (specs.getQuick(0).getPartitionBy().getQuick(i) instanceof ColumnExpression column
                    && WindowPartitions.supportsKeyType(column.getDataType())) {
                int count = 1;
                for (; count < specs.size(); count++) {
                    final ObjList<BoundExpression> keys = specs.getQuick(count).getPartitionBy();
                    boolean found = false;
                    for (int j = 0; j < keys.size(); j++) {
                        if (keys.getQuick(j) instanceof ColumnExpression other && column.getColumnId() == other.getColumnId()) {
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        break;
                    }
                }
                if (count == specs.size()) {
                    return input.getColumnIndexById(column.getColumnId());
                }
            }
        }
        return -1;
    }

    private static boolean hasOnlySymbolKeys(LatestByPlan plan, RecordMetadata metadata) {
        final OutputSchema input = plan.getChild().getOutput();
        final IntList keyIds = plan.getKeyColumnIds();
        for (int i = 0, n = keyIds.size(); i < n; i++) {
            if (!ColumnType.isSymbol(metadata.getColumnType(input.getColumnIndexById(keyIds.getQuick(i))))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Lowers the LATEST ON to the description of a {@link BatchLatestBy}. Over a derived input it emits the winners in
     * input order, the scan order legacy restores where the plan keeps the timestamp, and otherwise in the order of
     * their keys, which legacy's light forms emit. Over a table it reads newest first, until it found every key the
     * table can hold. Where {@code choice} runs it in parallel, hash partitions of its keys choose the latest rows.
     */
    RecordMetadata latestBy(LatestByPlan plan, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators,
                                    @Nullable SegmentDescriptor segment, StageChoice choice) throws SqlException {
        final ScanPlan scan = LogicalPlans.latestByScan(plan);
        final LatestByDescriptor descriptor = new LatestByDescriptor(generator.configuration, generator.mapConfiguration, plan, scan, metadata,
                choice.isParallel(), segment, segment != null && operators.size() == 0);
        try {
            descriptor.describeKeys(state.scope());
        } catch (Throwable th) {
            Misc.free(descriptor, th);
            throw th;
        }
        operators.add(descriptor);
        // the WITHIN prefixes on the scan keep the latest row of a key or drop the key, as legacy's index read does
        if (scan != null && scan.getWithin() != null) {
            operators.add(generator.describeFilter(scan.getWithin(), null, plan.getChild().getOutput(), metadata, metadata, null, null, null));
        }
        final GenericRecordMetadata latest = GenericRecordMetadata.copyOfNew(metadata);
        latest.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        return latest;
    }

    /**
     * Whether the projection is the payload of the sort over it, which computes it for the rows it emits.
     */
    boolean isSortPayload(ProjectPlan project) {
        for (int i = state.chainBase, n = state.chain.size(); i < n; i++) {
            if (state.chain.getQuick(i) instanceof SortPlan sort && sort.getChild() == project) {
                return sortPayload(sort) == project;
            }
        }
        return false;
    }

    /**
     * Lowers the projection over rows of {@code metadata} to the descriptor of the operator that computes it and returns
     * its metadata.
     */
    RecordMetadata project(ProjectPlan project, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        final boolean waitsForWal = hasWalWait(project);
        if (isReferencing(project) || waitsForWal) {
            // a column that reads an earlier column computes from its value in the row, as a level computes it
            final ObjList<LogicalPlan> steps = new ObjList<>(1);
            steps.add(project);
            return lazyProjection(steps, metadata, waitsForWal, waitsForWal, false, null, operators)
                    .getMetadata();
        }
        final ProjectionDescriptor projection = new ProjectionDescriptor(project, metadata, generator.isTableWriterResult && generator.feedsResult(project));
        try {
            projection.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(projection, th);
            throw th;
        }
        operators.add(projection);
        return projection.getMetadata();
    }

    /**
     * The descriptor of the lazy projection of {@code steps} over rows of {@code input}, which memoizes the computed
     * values of its first level and which it adds to {@code operators}, see {@link LazyProjectionDescriptor}.
     * {@code observer}: told of each step the projection evaluates, or null.
     */
    private LazyProjectionDescriptor lazyProjection(ObjList<LogicalPlan> steps, RecordMetadata input, boolean emitOneRow, boolean isOpenWaiting,
                                                    boolean isDeferringOutput, @Nullable LazyProjectionDescriptor.StepObserver observer,
                                                    ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        final LazyProjectionDescriptor lazy = new LazyProjectionDescriptor(steps, input, true, emitOneRow, isOpenWaiting, isDeferringOutput, observer);
        try {
            lazy.describe(state.scope());
        } catch (Throwable th) {
            Misc.free(lazy, th);
            throw th;
        }
        operators.add(lazy);
        return lazy;
    }

    /**
     * Lays out the columns of the projection over rows of {@code base} into {@code metadata}, and builds the function of
     * each computed column into {@code functions}, or, for a projection that computes through kernels, its kernel into
     * {@code kernels}, which holds null for a column of the input; exactly one of the two lists is null.
     * {@code hasColumnReads}: a column of the input gets a function that reads it too.
     */
    static void projectionColumns(ProjectPlan project, RecordMetadata base, GenericRecordMetadata metadata, IntList inputIndexes,
                                  @Nullable ObjList<Function> functions, boolean hasColumnReads, FunctionInstantiator instantiator,
                                  SqlExecutionContext executionContext, ObjList<MemoizerFunction> saved, @Nullable ObjList<BatchExpression> kernels)
            throws SqlException {
        assert !project.hasUpdateConversions();
        assert (functions == null) != (kernels == null) && (kernels == null || !hasColumnReads);
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        final boolean isComputed = LogicalPlans.isComputedProjection(project);
        final int count = project.getExpressions().size();
        final int slotCount = isReferencing(project) ? count : 0;
        final ProjectionScope projectionScope = slotCount > 0 ? new ProjectionScope() : null;
        if (projectionScope != null) {
            projectionScope.of(project, base);
        }
        final OutputSchema scope = projectionScope != null ? projectionScope.schema : input;
        final RecordMetadata scopeMetadata = projectionScope != null ? projectionScope.metadata : base;
        try {
            for (int i = 0; i < count; i++) {
                final BoundExpression expression = project.getExpressions().getQuick(i);
                final String name = uniqueName(metadata, output.getColumnName(i));
                final int type = output.getColumnType(i);
                if (expression instanceof ColumnExpression column && input.getColumnIndexById(column.getColumnId()) >= 0) {
                    final int index = input.getColumnIndexById(column.getColumnId());
                    inputIndexes.add(index);
                    if (kernels != null) {
                        kernels.add(null);
                    } else {
                        functions.add(hasColumnReads ? FunctionResolver.createColumn(expression.getPosition(), slotCount + index,
                                scopeMetadata) : null);
                    }
                    if (!isComputed) {
                        metadata.add(Chars.equals(base.getColumnName(index), name) ? base.getColumnMetadata(index) : TableColumnMetadata.copyOf(base, index, name));
                    } else {
                        final TableColumnMetadata columnMetadata = new TableColumnMetadata(name, type, IndexType.NONE, 0, base.isSymbolTableStatic(index), base.getMetadata(index));
                        columnMetadata.setParquetEncodingConfig(base.getColumnMetadata(index).getParquetEncodingConfig());
                        metadata.add(columnMetadata);
                    }
                    continue;
                }
                inputIndexes.add(-1);
                if (kernels != null) {
                    kernels.add(BatchExpression.compileColumn(expression, scope, scopeMetadata, instantiator, executionContext));
                    metadata.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, false, null));
                } else {
                    final Function function = BatchExpression.recordFunction(expression, scope, scopeMetadata, instantiator, executionContext, saved);
                    functions.add(function);
                    metadata.add(new TableColumnMetadata(name, type, IndexType.NONE, 0, false, function.getMetadata()));
                }
            }
            final int timestampIndex = LogicalPlans.projectedTimestampIndex(project, base.getTimestampIndex());
            assert timestampIndex < 0 || ColumnType.isTimestamp(metadata.getColumnType(timestampIndex));
            metadata.setTimestampIndex(timestampIndex);
        } catch (Throwable th) {
            Misc.freeObjList(kernels, th);
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * Lowers the window over {@code base} to the description of a {@link WindowDescriptor}, which builds each function in
     * the window context the existing engine builds it in, and returns the window's metadata. Where {@code choice} runs
     * it in parallel, the drivers compute partitions of its rows by the key every function partitions by.
     */
    RecordMetadata window(WindowPlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators,
                                  @Nullable SegmentDescriptor segment, StageChoice choice) throws SqlException {
        // Stage waiting inputs when the window requires complete values before it can visit the row.
        final PreEvaluation stage = windowWaits(plan) ? windowPreEvaluation(plan, base) : null;
        if (stage != null) {
            try {
                stage.describe(state.scope());
            } catch (Throwable th) {
                Misc.free(stage, th);
                throw th;
            }
            operators.add(stage);
        }
        IntHashSet readColumns = stage == null && !isStreamed(plan) ? windowInputColumns(plan, base.getTimestampIndex()) : null;
        if (readColumns != null && readColumns.size() == base.getColumnCount()) {
            readColumns = null;
        }
        final WindowDescriptor window = new WindowDescriptor(generator.configuration, plan, base, stage, cachedWindowProjection(plan), readColumns,
                readColumns != null && operators.size() == 0 && segment != null ? segment.getHandle() : null,
                choice.isParallel() ? windowPartitionColumn(plan, base) : -1);
        try {
            window.describeFunctions(state.scope());
        } catch (Throwable th) {
            Misc.free(window, th);
            throw th;
        }
        operators.add(window);
        return window.getMetadata();
    }

    /** The parent projection fused into the public full window record. */
    private @Nullable ProjectPlan cachedWindowProjection(WindowPlan plan) {
        if (plan.getAlgorithm() == WindowPlan.Algorithm.CACHED) {
            for (int i = 0, n = state.chain.size(); i < n; i++) {
                if (state.chain.getQuick(i) instanceof ProjectPlan project && project.getChild() == plan
                        && LogicalPlans.isWindowOutputProjection(project, plan)) {
                    return project;
                }
            }
        }
        return null;
    }

    /**
     * The stage that computes ahead of the window, for each row, the partition keys and the arguments that wait, and
     * settles those fixed for the execution, or null when only values that read a sub-query wait.
     */
    private static @Nullable PreEvaluation windowPreEvaluation(WindowPlan plan, RecordMetadata base) throws SqlException {
        final boolean followsDemand = BatchWindowCompiler.canStageStreamingWait(plan);
        if (followsDemand ? BatchWindowCompiler.needsResumableInputs(plan) : canResumeWindow(plan)) {
            return null;
        }
        final PreEvaluation stage = new PreEvaluation(plan.getChild().getOutput(), base, base, isStreamed(plan), followsDemand);
        for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
            final FunctionExpression call = plan.getFunctions().getQuick(i);
            final ObjList<BoundExpression> keys = BatchWindowCompiler.partitionInputs(call, plan.getSpecs().getQuick(i));
            for (int k = 0, m = keys.size(); k < m; k++) {
                preEvaluateWait(keys.getQuick(k), stage);
            }
            for (int a = 0, m = call.getArgumentCount(); a < m; a++) {
                preEvaluateWait(call.argumentAt(a), stage);
            }
        }
        return stage.isEmpty() ? null : stage;
    }

    /**
     * Whether the filter's predicate is the residual of {@code scan}, which the scan's segment evaluates.
     */
    static boolean isScanResidual(FilterPlan filter, @Nullable ScanPlan scan) {
        return scan != null && PlanRules.predicateScan(filter) == scan;
    }

    /**
     * Whether a column of the projection reads a column the projection computes.
     */
    static boolean isReferencing(ProjectPlan project) {
        return ProjectionFactoryGenerator.firstProjectionReference(project) >= 0;
    }

    /**
     * The keys a LATEST ON over a table requests, or failing that the keys it excludes: the key extraction never leaves
     * both.
     */
    static ObjList<BoundExpression> listedKeys(ScanPlan scan) {
        assert scan.getIndexKeys().size() == 0 || scan.getExcludedKeys().size() == 0;
        return scan.getIndexKeys().size() > 0 ? scan.getIndexKeys() : scan.getExcludedKeys();
    }

    /**
     * True when the sort under the LIMIT keeps only the rows it selects.
     */
    static boolean isSortLimit(LimitPlan limit) {
        final LogicalPlan input = limit.getChild();
        return LogicalPlans.hasSortUnderStableProjects(input) && ((SortPlan) LogicalPlans.skipProjects(input)).requiresSort();
    }

    /**
     * True when every function of the window evaluates in one pass over rows its input delivers in the window's order,
     * as the existing engine decides, and, for a window of kernels, as its kernels decide too: the kernels of the
     * frames where legacy streams wrong rows read the whole partition, see {@link BatchWindowCompiler#isStreamable}.
     */
    static boolean isStreamed(WindowPlan window) {
        final boolean isRouted = BatchWindowCompiler.isRouted(window);
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final FunctionExpression call = window.getFunctions().getQuick(i);
            if (spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered()
                    || (call.getFunctionFlags() & BoundExpression.MULTI_PASS) != 0
                    || isRouted && !BatchWindowCompiler.isStreamable(call, spec)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The index of key {@code key} of the sort in the rows it sorts: those of the input of its payload, or of its input.
     */
    static int sortInputColumn(SortPlan sort, int key) {
        return sortInputColumn(sort, key, sortPayload(sort));
    }

    private static int sortInputColumn(SortPlan sort, int key, @Nullable ProjectPlan payload) {
        final OutputSchema output = sort.getChild().getOutput();
        final int index = output.getColumnIndexById(sort.getColumnIds().getQuick(key));
        return payload == null ? index
                : payload.getChild().getOutput().getColumnIndexById(((ColumnExpression) payload.getExpressions().getQuick(index)).getColumnId());
    }

    /**
     * A sort can evaluate a scan's computed projection for just the rows it emits when the projected rows can be
     * read by row id and the sort keys pass through the projection. Forward-only expressions run in input order.
     */
    static @Nullable ProjectPlan sortPayload(SortPlan sort) {
        if (!sort.requiresSort() || !(sort.getChild() instanceof ProjectPlan project)
                || !LogicalPlans.isComputedProjection(project) || project.hasUpdateConversions()) {
            return null;
        }
        LogicalPlan rows = project.getChild();
        while (rows instanceof FilterPlan) {
            rows = rows.inputAt(0);
        }
        if (!(rows instanceof ScanPlan) && !(rows instanceof FunctionSourcePlan)) {
            return null;
        }
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            final int index = output.getColumnIndexById(sort.getColumnIds().getQuick(i));
            if (!(project.getExpressions().getQuick(index) instanceof ColumnExpression column) || input.getColumnIndexById(column.getColumnId()) < 0
                    || input.getColumnType(input.getColumnIndexById(column.getColumnId())) != output.getColumnType(index)) {
                return null;
            }
        }
        return PhysicalProperties.supportsRandomAccess(project) == PhysicalProperties.Capability.YES ? project : null;
    }

    /**
     * The descriptor of the LIMIT over rows of {@code metadata}, which the stages {@code operators} over {@code segment}
     * deliver.
     */
    LimitDescriptor limit(LimitPlan limit, @Nullable SegmentDescriptor segment, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators)
            throws SqlException {
        final boolean isScanRowCount = segment != null && segment.isScanProjection() && ChainTraits.ofDescribed(operators).isProjection();
        // the binder admits only constant and runtime-constant bounds, so building them generates no sub-query
        assert !readsSubquery(limit.getLo()) && !readsSubquery(limit.getHi());
        return new LimitDescriptor(limit, BatchCopier.forExecution(metadata), metadata.getColumnCount(), isScanRowCount);
    }

    /**
     * Lowers a node of the driver segment, for which {@code segment} is null, or of the segment that consumes it, and
     * adds the description of the operation it builds to {@code explained} unless that is null. The lowering and the
     * description of a stage that chooses how it runs read one choice, see {@link #choice}.
     */
    RecordMetadata lower(LogicalPlan plan, @Nullable ScanPlan scan, @Nullable SegmentDescriptor segment, RecordMetadata metadata,
                         ObjList<OperatorDescriptor<?>> operators, @Nullable ObjList<ExplainNode> explained) throws SqlException {
        final int operatorCount = operators.size();
        final StageChoice choice = choice(plan, metadata);
        if (!(plan instanceof UnaryPlan stage)) {
            throw new AssertionError("expected a unary stage: " + plan.getClass().getSimpleName());
        }
        final BatchStageRule<?> rule = BatchStageRule.of(stage);
        final RecordMetadata lowered = rule.lower(generator, stage, scan, segment, metadata, operators, choice);
        assert !rule.passesDemand(stage) || ChainTraits.ofDescribed(operators, operatorCount, operators.size()).isDemandTransparent()
                : "a stage stops demand that lowering passes on";
        if (explained != null && operators.size() > operatorCount) {
            explain(plan, choice, explained);
        }
        return lowered;
    }

    /**
     * How the stage that lowering {@code plan} over rows of {@code metadata} builds runs, for a stage that chooses it:
     * an aggregate or a SAMPLE BY, which run on one driver here and may say why, see
     * {@link BatchAggregatePlanner#serialChoice}, a window whose functions partition by one key the drivers can
     * partition its rows by, and a LATEST ON whose keys hash partitions can split, unless the symbol keys of its table
     * or its index choose its rows; null for another stage.
     */
    private @Nullable StageChoice choice(LogicalPlan plan, RecordMetadata metadata) {
        final Parallelism parallelism = state.parallelism();
        return switch (plan) {
            case AggregatePlan aggregate -> generator.aggregates.serialChoice(aggregate);
            case SampleByPlan sample -> generator.aggregates.serialChoice(sample);
            case WindowPlan window -> parallelism.isParallel() && !isStreamed(window) && !canResumeWindow(window)
                    && windowPartitionColumn(window, metadata) >= 0 ? parallelism.parallel(null) : StageChoice.SERIAL;
            case LatestByPlan latest -> {
                final ScanPlan scan = LogicalPlans.latestByScan(latest);
                yield parallelism.isParallel() && (scan == null || !hasOnlySymbolKeys(latest, metadata) && !isIndexedLatestBy(scan))
                        ? parallelism.parallel("hash partitions choose latest rows") : StageChoice.SERIAL;
            }
            default -> null;
        };
    }

    /**
     * Adds to {@code explained} the description of the operations that lowering {@code plan} builds, which shows the
     * stage as {@code choice}, the choice its lowering read, decided it runs, unless that is null.
     */
    void explain(LogicalPlan plan, @Nullable StageChoice choice, ObjList<ExplainNode> explained) {
        if (plan instanceof FillPlan fill && !(fill.getChild() instanceof SampleByPlan)) {
            final OutputSchema input = fill.getChild().getOutput();
            generator.sink.clear();
            generator.sink.put('[').put(input.getColumnName(input.getColumnIndexById(fill.getTimestampColumnId()))).put(']');
            explained.add(new ExplainNode("Sort").detail("keys", generator.sink).output(input));
        }
        final ExplainNode node = generator.explainer.explain(plan);
        if (choice != null) {
            node.choice(choice);
        }
        explained.add(node);
        if (plan instanceof SortPlan sort) {
            final ProjectPlan payload = sortPayload(sort);
            if (payload != null) {
                explained.add(generator.explainer.explain(payload).note("computes the rows the sort below it emits"));
            }
        }
    }

    /**
     * Lowers the sort over rows of {@code metadata}, a stage of the consumer of {@code segment} unless that is null, to the
     * description of a {@link BatchSort} and returns the sort's metadata. {@code candidates}: the top-k candidates of
     * the segment's drivers, which read the boundary of the sort's LIMIT, or null. The rows of a sort with a payload,
     * see {@link #sortPayload}, are those of the payload's input, and the sort computes the payload for the rows it
     * emits.
     */
    RecordMetadata sort(SortPlan sort, @Nullable ScanPlan scan, @Nullable SegmentDescriptor segment, RecordMetadata metadata,
                        ObjList<OperatorDescriptor<?>> operators, @Nullable Handle<ObjList<BatchTopKCandidates>> candidates) throws SqlException {
        if (!sort.requiresSort()) {
            final int timestamp = PhysicalProperties.timestampIndex(sort);
            if (metadata.getTimestampIndex() == timestamp) {
                return metadata;
            }
            final GenericRecordMetadata declared = GenericRecordMetadata.copyOfNew(metadata);
            declared.setTimestampIndex(timestamp);
            return declared;
        }
        final int keyCount = sort.getColumnIds().size();
        final IntList keys = new IntList(keyCount);
        final ProjectPlan payloadPlan = sortPayload(sort);
        for (int i = 0; i < keyCount; i++) {
            final int index = sortInputColumn(sort, i, payloadPlan);
            final boolean isDesc = sort.getDirections().getQuick(i) == SortDirection.DESCENDING;
            final NullPlacement placement = sort.getNullPlacement(i);
            keys.add(placement != null
                    ? SortColumn.encode(index, isDesc, placement == NullPlacement.FIRST)
                    : SortColumn.encode(index, isDesc));
        }
        // the binder lets some types that do not compare through, and legacy rejects them as it compiles the comparator
        RecordComparatorCompiler.validateKeyTypes(metadata, keys);
        final boolean isPresorted = sort.isLeadingKeyOrdered() || indexOrdersLeadingKey(sort, scan);
        OperatorDescriptor<?> payload = null;
        final RecordMetadata projected;
        if (payloadPlan != null) {
            final ObjList<OperatorDescriptor<?>> described = new ObjList<>(1);
            projected = project(payloadPlan, metadata, described);
            payload = described.getQuick(0);
        } else {
            projected = metadata;
        }
        try {
            final GenericRecordMetadata sorted = GenericRecordMetadata.copyOfNew(projected);
            sorted.setTimestampIndex(PhysicalProperties.timestampIndex(sort));
            // the first stage over the segment keeps the scan's frames where the segment maps its native pages
            final boolean useSourceRowId = segment != null && sortUsesFrameRowId(sort, scan);
            if (useSourceRowId) {
                segment.requireFrameRowIds(operators);
            }
            operators.add(new SortDescriptor(generator.configuration, metadata, keys, sortLimit(sort), isPresorted, useSourceRowId,
                    segment != null ? segment.getHandle() : null, segment != null && operators.size() == 0, candidates, payload,
                    payloadPlan != null ? sorted : null));
            return sorted;
        } catch (Throwable th) {
            Misc.free(payload, th);
            throw th;
        }
    }

    /**
     * The highest chain position of the stages that evaluate with an order-sensitive projection at {@code bottom}, row
     * by row: the filters and projections above it and an aggregate over them, which read its values lazily, and the
     * LIMITs below the first filter, which keep or skip rows whatever the projections compute. {@code bottom} when the
     * chain there has none.
     */
    int orderSensitiveTop(int bottom, int base, boolean hasDeferredInput) {
        final LogicalPlan start = state.chain.getQuick(bottom);
        if (!hasDeferredInput && !hasUnstableStage(start)) {
            return bottom;
        }
        int top = bottom;
        boolean hasFilter = start instanceof FilterPlan;
        boolean hasProjection = hasDeferredInput || start instanceof ProjectPlan;
        for (int i = bottom - 1; i >= base; i--) {
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof FilterPlan) {
                hasFilter = true;
            } else if (plan instanceof ProjectPlan) {
                hasProjection = true;
            } else if (!(plan instanceof LimitPlan && !hasFilter)) {
                if (hasProjection && plan instanceof AggregatePlan aggregate && !aggregate.hasGroupingSets()) {
                    return i;
                }
                break;
            }
            top = i;
        }
        return hasProjection ? top : bottom;
    }

    /**
     * Lowers the order-sensitive projection at {@code bottom} and the stages up to {@code top} that evaluate with it.
     * The LIMITs go first: below the projections, they skip rows as legacy's cursors skip them, without computing
     * them. The filters and projections become one {@link BatchLazyProjection}, which computes a value of
     * the order-sensitive projection when a stage, or the aggregate that reads the projections, first reads it, as
     * legacy does.
     */
    RecordMetadata lowerOrderSensitive(int bottom, int top, @Nullable ScanPlan scan, @Nullable SegmentDescriptor segment,
                                       RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators, ObjList<ExplainNode> explained,
                                               boolean hasLazyStage) throws SqlException {
        for (int i = bottom - 1; i >= top; i--) {
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof LimitPlan) {
                metadata = lower(plan, scan, segment, metadata, operators, explained);
            } else {
                hasLazyStage = true;
            }
        }
        if (!hasLazyStage) {
            return lower(state.chain.getQuick(bottom), scan, segment, metadata, operators, explained);
        }
        // the projections and filters bottom up, which the lazy projection evaluates unless it elides a projection
        final ObjList<LogicalPlan> steps = new ObjList<>();
        // the expressions the projection initializes when it opens
        final ObjList<BoundExpression> evaluated = new ObjList<>();
        boolean waitsForWal = false;
        boolean hasComputedColumn = false;
        for (int i = bottom; i >= top; i--) {
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof ProjectPlan project) {
                waitsForWal |= hasWalWait(project);
                evaluated.addAll(project.getExpressions());
                for (int j = 0, n = project.getExpressions().size(); j < n; j++) {
                    hasComputedColumn |= !(project.getExpressions().getQuick(j) instanceof ColumnExpression);
                }
                steps.add(plan);
            } else if (plan instanceof FilterPlan filter) {
                waitsForWal |= SqlExecutionRequirements.requiresLiveWalProgress(filter.getPredicate());
                evaluated.add(filter.getPredicate());
                steps.add(plan);
            }
        }
        final int projectionNode = explained.size();
        final boolean isOpenWaiting = BatchOpen.canSuspend(evaluated);
        final LazyProjectionDescriptor.StepObserver explainStep = step -> explained.add(generator.explainer.explain(step));
        if (state.chain.getQuick(top) instanceof AggregatePlan aggregate) {
            if (waitsForWal && !hasComputedColumn) {
                metadata = lazyProjection(steps, metadata, waitsForWal, isOpenWaiting, false, explainStep, operators).getMetadata();
                metadata = generator.aggregates.aggregate(aggregate, metadata, operators);
            } else {
                metadata = generator.aggregates.lazyAggregate(aggregate, new LazyProjectionDescriptor(steps, metadata, true, waitsForWal, isOpenWaiting, false,
                        explainStep), operators);
            }
            explained.add(generator.explainer.explain(aggregate).choice(generator.aggregates.serialChoice(aggregate)));
        } else {
            metadata = lazyProjection(steps, metadata, waitsForWal, isOpenWaiting, !waitsForWal && generator.feedsResult(state.chain.getQuick(top)),
                    explainStep, operators).getMetadata();
        }
        final int readers = explained.size() - projectionNode - 1;
        if (readers > 0) {
            explained.getQuick(projectionNode).note(readers == 1 ? "computes each value when the operation above it first reads it"
                    : "computes each value when one of the " + readers + " operations above it first reads it");
        }
        return metadata;
    }

    /**
     * Adds a level of a {@link BatchLazyProjection} for the projection over {@code base}, the metadata of the level
     * below or of the input, and returns its metadata. The computed values of the first level compute once a row.
     */
    static RecordMetadata lazyLevel(ProjectPlan project, ObjList<BatchLazyProjection.Level> levels, ObjList<MemoizerFunction> memoizers,
                                    RecordMetadata base, boolean memoize, FunctionInstantiator instantiator, SqlExecutionContext executionContext)
            throws SqlException {
        final int count = project.getExpressions().size();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final IntList baseIndexes = new IntList(count);
        final ObjList<Function> functions = new ObjList<>(count);
        projectionColumns(project, base, metadata, baseIndexes, functions, true, instantiator, executionContext, memoizers, null);
        final BatchLazyProjection.Level below = levels.size() > 0 ? levels.getLast() : null;
        final boolean isReferencing = isReferencing(project);
        final IntList inputIndexes = new IntList(count);
        for (int i = 0; i < count; i++) {
            final int baseIndex = baseIndexes.getQuick(i);
            if (baseIndex >= 0) {
                inputIndexes.add(below == null ? baseIndex : below.getInputIndex(baseIndex));
            } else {
                inputIndexes.add(-1);
                // a value another column of the level reads computes once a row too
                final MemoizerFunction memoizer = below == null && memoize || isReferencing ? MemoizerFunction.newInstance(functions.getQuick(i)) : null;
                if (memoizer != null) {
                    functions.setQuick(i, memoizer);
                    memoizers.add(memoizer);
                }
            }
        }
        levels.add(new BatchLazyProjection.Level(metadata, functions, inputIndexes, isReferencing));
        return metadata;
    }

    boolean indexOrdersLeadingKey(SortPlan sort, @Nullable ScanPlan scan) {
        if (scan == null || !isIndexRead(scan.getAccessPath()) || scan.getIndexOrder() == IndexOrder.KEY
                || scan.getResidual() != null || !sort.requiresSort() || sort.getColumnIds().size() != 1 || sortLimit(sort) == null
                || sort.getNullPlacement(0) != null) {
            return false;
        }
        LogicalPlan input = sort.getChild();
        int key = sort.getColumnIds().getQuick(0);
        while (input instanceof ProjectPlan project && !LogicalPlans.isComputedProjection(project)) {
            key = ((ColumnExpression) project.getExpressions().getQuick(project.getOutput().getColumnIndexById(key))).getColumnId();
            input = project.getChild();
        }
        // the index reads each key's rows in the order the table keeps them in, in the scan's direction
        return (input == scan || input instanceof FilterPlan filter && isScanResidual(filter, scan))
                && StorageOrderProof.keyRowsReadDirection(scan, scan, key, sort.getDirections().getQuick(0)) == scan.getScanDirection();
    }

    boolean supportsTopKCandidates(SortPlan sort) {
        final LimitPlan limit = sortLimit(sort);
        if (sort.getColumnIds().size() != 1 || sort.isLeadingKeyOrdered() || !sort.requiresSort() || limit == null || !canPrefilter(limit)
                || sort.getNullPlacement(0) != null) {
            return false;
        }
        final OutputSchema input = sort.getChild().getOutput();
        return switch (ColumnType.tagOf(input.getColumnType(input.getColumnIndexById(sort.getColumnIds().getQuick(0))))) {
            case ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> true;
            default -> false;
        };
    }

    @Nullable LimitPlan sortLimit(SortPlan sort) {
        for (int i = state.chainBase, n = state.chain.size(); i < n; i++) {
            if (state.chain.getQuick(i) instanceof LimitPlan limit && isSortLimit(limit) && LogicalPlans.skipProjects(limit.getChild()) == sort) {
                return limit;
            }
        }
        return null;
    }
}
