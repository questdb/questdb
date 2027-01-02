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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.expr.PhysicalLazyProjection;
import io.questdb.griffin.batch.expr.PhysicalProjection;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.sort.PhysicalLimit;
import io.questdb.griffin.batch.sort.PhysicalSort;
import io.questdb.griffin.batch.sort.PhysicalSortedInput;
import io.questdb.griffin.batch.window.BatchWindowCompiler;
import io.questdb.griffin.batch.window.PhysicalWindowStep;
import io.questdb.griffin.batch.window.WindowSteps;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.codegen.ProjectionFactoryGenerator;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.RecordFreeFunctionFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.PlanRules.firstUnstable;
import static io.questdb.griffin.batch.plan.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.plan.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.plan.PlanRules.isIndexRead;
import static io.questdb.griffin.batch.plan.PlanRules.uniqueName;

/**
 * Lowers the single-input plans of a chain into operators for {@link BatchPlanGenerator}.
 */
public final class BatchOperatorLowering {
    // Bound early-exit BatchDistinct so negative or large LIMITs use parallel HashGroups instead of 1T distinct merge.
    private static final long MAX_GROUP_LIMIT = 16_384;
    private final BatchPlanGenerator generator;
    private final GenerationState state;
    private boolean isLoweringDriverStage;

    BatchOperatorLowering(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * Whether a sort under {@code limit} keeps at most a batch of rows, as constant bounds tell. Bounds that only an
     * execution knows are taken to, as those of a page of a result do.
     */
    static boolean keepsFewRows(LimitPlan limit) {
        final LimitBounds.Values bounds = constantBounds(limit);
        return bounds == null || BatchRuntime.isSmall(bounds.getLimit());
    }

    /**
     * Whether {@code limit} passes at most a batch of the first rows of its input on, or of those that follow the rows it
     * skips, and so ends its read. Bounds that only an execution knows are taken as for {@link #keepsFewRows}.
     */
    static boolean readsFewRows(LimitPlan limit) {
        final LimitBounds.Values bounds = constantBounds(limit);
        return bounds == null || bounds.isFirstN() && BatchRuntime.isSmall(bounds.getHi());
    }

    public static boolean isElided(ProjectPlan project, RecordMetadata base) {
        final int baseTimestampIndex = base.getTimestampIndex();
        return PhysicalProperties.isPassThroughProjection(project, base, LogicalPlans.projectedTimestampIndex(project, baseTimestampIndex), baseTimestampIndex);
    }

    /**
     * The scan whose rows reach the sort through stages that pass the rows on as they are, or null.
     */
    private static @Nullable ScanPlan sortedScan(SortPlan sort) {
        LogicalPlan input = sort.getChild();
        while (input instanceof FilterPlan || input instanceof ProjectPlan project && firstUnstable(project.getExpressions()) == null
                || input instanceof LimitPlan || input instanceof SortPlan inner && !inner.requiresSort()) {
            input = input.inputAt(0);
        }
        return input instanceof ScanPlan scan ? scan : null;
    }

    /**
     * Whether rows of equal keys go by frames that are the partitions, up to the most rows of a frame, see
     * {@link PhysicalSortedInput.TieOrder#ofIds}. How a scan cuts its frames tells only where it reads backward and the sort does not
     * turn that round: the other ids rise with the rows of the table. The frames are those of the legacy engine, which cuts a
     * partition for its workers where these filter the frames, and reads it on one thread otherwise.
     */
    private static boolean tiesFollowPartitions(SortPlan sort) {
        final ScanPlan scan = sortedScan(sort);
        return scan != null && scan.getScanDirection() == SortDirection.DESCENDING && !isServing(scan, sort)
                && (scan.getResidual() == null || scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES);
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
     * Lowers the projection over rows of {@code metadata} to the physical operators that compute it and returns
     * its metadata.
     */
    RecordMetadata project(ProjectPlan project, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        if (isReferencing(project) && !PlanRules.isByRow(project) && firstUnstable(project.getExpressions()) == null) {
            return PhysicalProjection.addStages(project, metadata, isTableResult(project), state.scope(), operators);
        }
        return projectAtOnce(project, metadata, operators);
    }

    /**
     * As {@link #project}, by one operator.
     */
    private RecordMetadata projectAtOnce(ProjectPlan project, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        // one that waits for WAL progress puts out a row at a time, as it waits only at a row that reads what it waits for
        final boolean waitsForWal = hasWalWait(project);
        if (isReferencing(project) || PlanRules.isByRow(project)) {
            // a column that reads an earlier column computes from its value in the row, as a level computes it
            final ObjList<LogicalPlan> steps = new ObjList<>(1);
            steps.add(project);
            return lazyProjection(steps, metadata, waitsForWal, waitsForWal, false, null, operators).getMetadata();
        }
        final BuildRowNumbers numbers = state.rowNumbers.get(project);
        final BitSet compactRoots = numbers == null && !isTableResult(project) ? compactRootsOf(project) : null;
        final PhysicalProjection projection = PhysicalProjection.of(project, metadata, isTableResult(project), numbers, compactRoots, state.scope());
        operators.add(projection);
        return projection.getMetadata();
    }

    /**
     * Marks wide-decimal computed columns of {@code project} as compactable when {@code project}
     * and its direct chain consumer stay in the same segment without a gather/fan-out boundary
     * and every reader in the consumer accepts {@link ColumnView#LAYOUT_COMPACT} natively.
     */
    private @Nullable BitSet compactRootsOf(ProjectPlan project) {
        if (state.hasLevel4RuntimeFilters(project)) {
            return null;
        }
        LogicalPlan parent = null;
        int parentIndex = -1;
        for (int i = state.chainBase, n = state.chain.size(); i < n; i++) {
            final LogicalPlan candidate = state.chain.getQuick(i);
            if (candidate.inputCount() == 1 && candidate.inputAt(0) == project) {
                parent = candidate;
                parentIndex = i;
                break;
            }
        }
        if (parent == null || !staysInSameSegment(parent, parentIndex)) {
            return null;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        BitSet compactRoots = null;
        int computedIndex = 0;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expr = expressions.getQuick(i);
            if (expr instanceof ColumnExpression column && input.getColumnIndexById(column.getColumnId()) >= 0) {
                continue;
            }
            final int type = output.getColumnType(i);
            if (ColumnType.isDecimal(type) && ColumnType.sizeOf(type) > Long.BYTES
                    && consumerAcceptsCompact(parent, output.getColumnId(i))) {
                if (compactRoots == null) {
                    compactRoots = new BitSet();
                }
                compactRoots.set(computedIndex);
            }
            computedIndex++;
        }
        return compactRoots;
    }

    private boolean mayFanOutFrom(int top) {
        final int base = state.chainBase;
        int idx = top;
        while (idx >= base && generator.segments.runsInDrivers(state.chain.getQuick(idx))) {
            idx--;
        }
        if (idx < base) {
            return state.isReadInDrivers && top >= base;
        }
        return switch (state.chain.getQuick(idx)) {
            case AggregatePlan aggregate -> !aggregate.isSingleGroup() && BatchAggregatePlanner.canGroup(aggregate);
            case SortPlan sort -> {
                final LimitPlan limit = sortLimit(sort);
                yield sortsInDrivers(sort) && (limit == null || !keepsFewRows(limit));
            }
            case WindowPlan window -> generator.keepsRowsInDrivers(window);
            case SampleByPlan sample -> idx == top && BatchAggregatePlanner.canRunInDrivers(sample);
            default -> false;
        };
    }

    private boolean staysInSameSegment(LogicalPlan parent, int parentIndex) {
        final boolean isParallel = state.parallelism().isParallel();
        if (isLoweringDriverStage) {
            if (parent instanceof ProjectPlan outer) {
                return generator.segments.runsInDrivers(outer)
                        && !generator.segments.isConsumerDemanded(outer.getExpressions(), state.demandBase, parentIndex)
                        && !isSortPayload(outer)
                        && !outer.hasUpdateConversions()
                        && firstUnstable(outer.getExpressions()) == null;
            }
            // the one driver of a serial plan hands its batches to the aggregate as they are
            if (parent instanceof AggregatePlan aggregate) {
                return !isParallel || BatchAggregatePlanner.canGroup(aggregate);
            }
            if (parent instanceof SampleByPlan sample) {
                return isParallel ? BatchAggregatePlanner.canSample(sample) : sample.isFillNone();
            }
            return false;
        }
        if (parent instanceof ProjectPlan outer) {
            return !isReferencing(outer)
                    && !PlanRules.isByRow(outer)
                    && !isSortPayload(outer)
                    && !outer.hasUpdateConversions()
                    && firstUnstable(outer.getExpressions()) == null
                    && !hasUnstableStage(outer)
                    && (!isParallel || !mayFanOutFrom(parentIndex));
        }
        if (parent instanceof SampleByPlan sample) {
            return sample.isFillNone() && (!isParallel || !BatchAggregatePlanner.canRunInDrivers(sample));
        }
        if (parent instanceof AggregatePlan aggregate) {
            return !isParallel || aggregate.isSingleGroup() || !BatchAggregatePlanner.canGroup(aggregate);
        }
        return false;
    }

    private static boolean isPureNative(BoundExpression expression) {
        if (expression instanceof FunctionExpression call) {
            final FunctionFactoryDescriptor overload = call.getOverload();
            if (overload.getScalarLowering() == null) {
                return false;
            }
            final FunctionFactory impl = overload.getImplementation();
            if (impl instanceof HostFunctionFactory || impl instanceof RecordFreeFunctionFactory) {
                return false;
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!isPureNative(call.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        return !(expression instanceof io.questdb.griffin.plan.logical.CursorExpression);
    }

    private static AggregateLowering.Family baseAggregateLowering(FunctionExpression agg) {
        FunctionFactoryDescriptor desc = agg.getOverload();
        while (desc.getImplementation() instanceof FilteredAggregateFactory filtered) {
            desc = filtered.getBase();
        }
        return desc.getAggregateLowering();
    }

    private boolean consumerAcceptsCompact(LogicalPlan parent, int columnId) {
        if (parent instanceof GroupingPlan grouping) {
            final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
            for (int i = 0, n = keys.size(); i < n; i++) {
                final BoundExpression key = keys.getQuick(i);
                if (SqlExecutionRequirements.isObserved(key) || LogicalPlans.readsColumn(key, columnId)) {
                    return false;
                }
            }
            final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                final FunctionExpression agg = aggregates.getQuick(i);
                if (SqlExecutionRequirements.isObserved(agg)) {
                    return false;
                }
                final AggregateLowering.Family family = baseAggregateLowering(agg);
                final boolean isCompactAgg = family == AggregateLowering.Family.SUM
                        || family == AggregateLowering.Family.AVG
                        || family == AggregateLowering.Family.AVG_RESCALE;
                for (int j = 0, m = agg.getArgumentCount(); j < m; j++) {
                    final BoundExpression arg = agg.argumentAt(j);
                    if (arg instanceof ColumnExpression col && col.getColumnId() == columnId) {
                        if (!isCompactAgg || j != 0) {
                            return false;
                        }
                    } else if (LogicalPlans.readsColumn(arg, columnId) && !isPureNative(arg)) {
                        return false;
                    }
                }
            }
            return true;
        }
        if (parent instanceof ProjectPlan outer) {
            final ObjList<BoundExpression> outerExprs = outer.getExpressions();
            for (int i = 0, n = outerExprs.size(); i < n; i++) {
                final BoundExpression expr = outerExprs.getQuick(i);
                if (expr instanceof ColumnExpression col && col.getColumnId() == columnId) {
                    return false;
                }
                if (LogicalPlans.readsColumn(expr, columnId) && !isPureNative(expr)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    /**
     * The physical node of the lazy projection of {@code steps} over rows of {@code input}, which memoizes the computed
     * values of its first level and which it adds to {@code operators}, see {@link PhysicalLazyProjection}.
     * {@code observer}: told of each step the projection evaluates, or null.
     */
    private PhysicalLazyProjection lazyProjection(ObjList<LogicalPlan> steps, RecordMetadata input, boolean emitOneRow, boolean isOpenWaiting,
                                                  boolean isDeferringOutput, @Nullable PhysicalLazyProjection.StepObserver observer,
                                                  ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final PhysicalLazyProjection lazy = new PhysicalLazyProjection(steps, input, true, emitOneRow, isOpenWaiting, isDeferringOutput, observer);
        operators.add(lazy);
        return lazy;
    }

    /**
     * The columns of the projection over rows of {@code base}, and in {@code inputIndexes} the input column each passes
     * on, -1 for a computed column.
     */
    public static GenericRecordMetadata projectionLayout(ProjectPlan project, RecordMetadata base, IntList inputIndexes) {
        assert !project.hasUpdateConversions();
        final OutputSchema input = project.getChild().getOutput();
        final OutputSchema output = project.getOutput();
        final boolean isComputed = LogicalPlans.isComputedProjection(project);
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final String name = uniqueName(metadata, output.getColumnName(i));
            final int type = output.getColumnType(i);
            final int index = project.getExpressions().getQuick(i) instanceof ColumnExpression column ? input.getColumnIndexById(column.getColumnId()) : -1;
            inputIndexes.add(index);
            if (index >= 0) {
                addInputColumn(metadata, base, index, name, type, isComputed);
            } else {
                metadata.add(PlanMetadata.computedColumn(name, type, output, i));
            }
        }
        final int timestampIndex = LogicalPlans.projectedTimestampIndex(project, base.getTimestampIndex());
        assert timestampIndex < 0 || ColumnType.isTimestamp(metadata.getColumnType(timestampIndex));
        metadata.setTimestampIndex(timestampIndex);
        return metadata;
    }

    /**
     * Adds the metadata of a projection's column {@code name} of {@code type} that passes on column {@code index} of
     * {@code base}: the input column's own, unless the projection computes, see {@link LogicalPlans#isComputedProjection}.
     */
    private static void addInputColumn(GenericRecordMetadata metadata, RecordMetadata base, int index, String name, int type, boolean isComputed) {
        if (!isComputed) {
            metadata.add(Chars.equals(base.getColumnName(index), name) ? base.getColumnMetadata(index) : TableColumnMetadata.copyOf(base, index, name));
        } else {
            final TableColumnMetadata columnMetadata = new TableColumnMetadata(name, type, IndexType.NONE, 0, base.isSymbolTableStatic(index), base.getMetadata(index));
            columnMetadata.setParquetEncodingConfig(base.getColumnMetadata(index).getParquetEncodingConfig());
            metadata.add(columnMetadata);
        }
    }

    /**
     * Lowers the window over {@code base} to stages of one driver, the steps of the Rust engine behind the projection that
     * computes what they read, see {@link WindowSteps}, and returns the window's metadata. Drivers take the rows of other
     * windows together, see {@link BatchPlanGenerator#driven}.
     */
    RecordMetadata window(WindowPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators, @Nullable PhysicalSegment segment)
            throws SqlException {
        final Handle<DriverSegment> rows = operators.size() == 0 && segment != null && segment.canReadLate() ? segment.getHandle() : null;
        final WindowSteps steps = WindowSteps.of(plan, base, isStreamed(plan), rows != null, generator.projectedWindowColumns(plan));
        steps.getProjection().addTo(operators, state.scope());
        for (int i = 0, n = steps.getStepCount(); i < n; i++) {
            operators.add(new PhysicalWindowStep(steps.getStep(i), rows));
        }
        steps.addLateRead(operators);
        return steps.getMetadata();
    }

    /**
     * Whether the filter's predicate is the residual of {@code scan}, which the scan's segment evaluates.
     */
    static boolean isScanResidual(FilterPlan filter, @Nullable ScanPlan scan) {
        return scan != null && PlanRules.predicateScan(filter) == scan;
    }

    /**
     * Whether a table writer reads the rows of the projection directly without a tail-copying LIMIT in between.
     */
    private boolean isTableResult(ProjectPlan project) {
        return generator.isTableWriterResult && generator.feedsResultDirect(project);
    }

    /**
     * Whether a column of the projection reads a column the projection computes.
     */
    public static boolean isReferencing(ProjectPlan project) {
        return ProjectionFactoryGenerator.firstProjectionReference(project) >= 0;
    }

    /**
     * The keys a LATEST ON over a table requests, or failing that the keys it excludes: the key extraction never leaves
     * both.
     */
    public static ObjList<BoundExpression> listedKeys(ScanPlan scan) {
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
     * The bounds of {@code limit}, or null where only an execution knows them or its open rejects them.
     */
    static LimitBounds.@Nullable Values constantBounds(LimitPlan limit) {
        final BoundExpression hi = limit.getHi();
        if (!(limit.getLo() instanceof ConstantExpression lo) || hi != null && !(hi instanceof ConstantExpression)) {
            return null;
        }
        final LimitBounds.Values bounds = new LimitBounds.Values();
        try {
            bounds.of(LogicalPlans.limitValue(lo), hi == null ? 0 : LogicalPlans.limitValue((ConstantExpression) hi), hi != null, limit.getPosition());
        } catch (SqlException e) {
            return null;
        }
        return bounds;
    }

    /**
     * Whether any call of {@code window} executes a window kernel step (i.e. is not a constant call),
     * matching {@link DriverRows#endWindow(WindowPlan, WindowSteps)} when {@link WindowSteps#getStepCount()} is 0.
     */
    private static boolean hasWindowSteps(WindowPlan window) {
        final OutputSchema input = window.getChild().getOutput();
        final int timestampType = input.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : input.getColumnType(input.getTimestampIndex());
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            if (!BatchWindowCompiler.isConstantCall(window.getFunctions().getQuick(i), window.getSpecs().getQuick(i), timestampType)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the window passes its rows on as they come: they come in the order of each of its calls, and each computes a
     * row's result from the rows before it, see {@link BatchWindowCompiler#isStreamable}. A stream keeps no text to tell
     * the peers of the next row.
     */
    public static boolean isStreamed(WindowPlan window) {
        final OutputSchema input = window.getChild().getOutput();
        final int timestampType = input.getTimestampIndex() < 0 ? ColumnType.UNDEFINED : input.getColumnType(input.getTimestampIndex());
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            final FunctionExpression call = window.getFunctions().getQuick(i);
            if (BatchWindowCompiler.isConstantCall(call, spec, timestampType)) {
                continue;
            }
            if (BatchWindowCompiler.isEmptyFrame(call, spec, timestampType)) {
                return false;
            }
            if (spec.getOrderByColumnIds().size() > 0 && !spec.isOrderDelivered()
                    || (call.getFunctionFlags() & BoundExpression.MULTI_PASS) != 0
                    || !BatchWindowCompiler.isStreamable(call, spec)
                    || BatchWindowCompiler.readsPeers(call) && !BatchWindowCompiler.canStorePeerKeys(spec, input)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The index of key {@code key} of the sort in the rows it sorts: those of the input of {@code payload}, or of its input
     * where that is null.
     */
    private static int sortInputColumn(SortPlan sort, int key, @Nullable ProjectPlan payload) {
        final OutputSchema output = sort.getChild().getOutput();
        final int index = output.getColumnIndexById(sort.getColumnIds().getQuick(key));
        return payload == null ? index
                : payload.getChild().getOutput().getColumnIndexById(((ColumnExpression) payload.getExpressions().getQuick(index)).getColumnId());
    }

    /**
     * The computed projection under the sort that it evaluates for just the rows it emits, or null: the sort keys pass
     * through the projection, and no expression has to run in input order. The sort keeps the rows of a scan by locator, or
     * their columns. Of other rows it copies what the expressions read, which pays where a LIMIT drops most of the rows.
     */
    @Nullable ProjectPlan sortPayload(SortPlan sort) {
        if (!sort.requiresSort() || !(sort.getChild() instanceof ProjectPlan project)
                || !LogicalPlans.isComputedProjection(project) || project.hasUpdateConversions()
                || state.hasLevel4RuntimeFilters(project) || generator.sharedResults.isProducer(project)) {
            return null;
        }
        LogicalPlan rows = project.getChild();
        while (rows instanceof FilterPlan) {
            rows = rows.inputAt(0);
        }
        if (rows instanceof ScanPlan || rows instanceof FunctionSourcePlan) {
            if (PhysicalProperties.supportsRandomAccess(project) != PhysicalProperties.Capability.YES) {
                return null;
            }
        } else {
            final LimitPlan limit = sortLimit(sort);
            if (limit == null || !keepsFewRows(limit) || PhysicalProperties.projectionRandomAccess(project) != PhysicalProperties.Capability.YES) {
                return null;
            }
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
        return project;
    }

    /**
     * The physical node of the LIMIT over rows of {@code metadata}, which the stages {@code operators} over {@code segment}
     * deliver.
     */
    PhysicalLimit limit(LimitPlan limit, @Nullable PhysicalSegment segment, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators)
            throws SqlException {
        if (segment != null && LogicalPlans.mayKeepLastRows(limit)) {
            segment.requireTailSnapshot();
        }
        final boolean isScanRowCount = segment != null && segment.isScanProjection() && ChainTraits.ofPhysical(operators).isProjection();
        // SubqueryCatalog prepares any scalar subquery in the runtime-constant bounds and BatchPlanExplainer claims it
        return new PhysicalLimit(limit, BatchCopier.forExecution(metadata), metadata.getColumnCount(), isScanRowCount);
    }

    RecordMetadata lowerDriverStage(LogicalPlan plan, @Nullable ScanPlan scan, RecordMetadata metadata,
                                    ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final boolean prev = isLoweringDriverStage;
        isLoweringDriverStage = true;
        try {
            return lower(plan, scan, null, metadata, operators, true);
        } finally {
            isLoweringDriverStage = prev;
        }
    }

    RecordMetadata lowerDriverStageHidden(LogicalPlan plan, RecordMetadata metadata,
                                          ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final boolean prev = isLoweringDriverStage;
        isLoweringDriverStage = true;
        try {
            return lower(plan, null, null, metadata, operators, false);
        } finally {
            isLoweringDriverStage = prev;
        }
    }

    /**
     * Lowers a node of the driver segment, for which {@code segment} is null, or of the segment that consumes it, and
     * with {@code isShown}, shows the operation it builds in EXPLAIN, see {@link #explain}. The lowering and the
     * description of a stage that chooses how it runs read one choice, see {@link #choice}.
     */
    RecordMetadata lower(LogicalPlan plan, @Nullable ScanPlan scan, @Nullable PhysicalSegment segment, RecordMetadata metadata,
                         ObjList<PhysicalOperator<?>> operators, boolean isShown) throws SqlException {
        final int operatorCount = operators.size();
        final StageChoice choice = choice(plan);
        if (!(plan instanceof UnaryPlan stage)) {
            throw new AssertionError("expected a unary stage: " + plan.getClass().getSimpleName());
        }
        final BatchStageRule<?> rule = BatchStageRule.of(stage);
        final RecordMetadata lowered = rule.lower(generator, stage, scan, segment, metadata, operators, choice);
        assert !rule.passesDemand(stage) || ChainTraits.ofPhysical(operators, operatorCount, operators.size()).isDemandTransparent()
                : "a stage stops demand that lowering passes on";
        if (isShown && operators.size() > operatorCount) {
            PhysicalOperator.joinLast(operators, operatorCount);
            explain(plan, choice, operators.getLast());
        }
        return lowered;
    }

    /**
     * How the stage that lowering {@code plan} over rows of {@code metadata} builds runs, for a stage that chooses it:
     * an aggregate or a SAMPLE BY, which run on one driver here and may say why, see
     * {@link BatchAggregatePlanner#serialChoice}; null for another stage.
     */
    private @Nullable StageChoice choice(LogicalPlan plan) {
        return switch (plan) {
            case AggregatePlan aggregate -> generator.aggregates.serialChoice(aggregate);
            case SampleByPlan sample -> generator.aggregates.serialChoice(sample);
            default -> null;
        };
    }

    /**
     * Shows the operations that lowering {@code plan} builds in EXPLAIN as {@code owner}, the physical node that emits the
     * stage's output, see {@link PhysicalNode#show}, as {@code choice}, the choice its lowering read, decided it runs,
     * unless that is null.
     */
    void explain(LogicalPlan plan, @Nullable StageChoice choice, PhysicalNode<?> owner) {
        if (plan instanceof WindowPlan window && !hasWindowSteps(window)) {
            return;
        }
        if (plan instanceof FillPlan fill && BatchAggregatePlanner.sortsBuckets(fill)) {
            final OutputSchema input = fill.getChild().getOutput();
            generator.sink.clear();
            generator.sink.put('[').put(input.getColumnName(input.getColumnIndexById(fill.getTimestampColumnId()))).put(']');
            owner.show(new ExplainNode("Sort").detail("keys", generator.sink).output(input).keepRows());
        }
        if (plan instanceof SampleByPlan sample && !sample.isFillNone()) {
            // the groups under the fill show as the SAMPLE BY
            final ExplainNode node = generator.explainer.explainFill(sample);
            if (generator.state.parallelism().isParallel() && generator.deliveries.of(sample).isBrief() && generator.state.parallelism().isSerialNoted()) {
                node.note("streams buckets for a small LIMIT");
            }
            owner.show(node);
            return;
        }
        final ExplainNode node = generator.explainer.explain(plan);
        if (plan instanceof FillPlan && generator.state.parallelism().isParallel() && generator.deliveries.of(plan).isBrief()
                && generator.state.parallelism().isSerialNoted()) {
            node.note("streams buckets for a small LIMIT");
        }
        if (choice != null) {
            node.choice(choice);
        }
        owner.show(node);
        if (plan instanceof SortPlan sort) {
            final ProjectPlan payload = sortPayload(sort);
            if (payload != null) {
                owner.show(explainPayload(payload));
            }
        }
    }

    private ExplainNode explainPayload(ProjectPlan payload) {
        return generator.explainer.explain(payload).note("computes the rows the sort below it emits");
    }

    /**
     * Lowers the sort over rows of {@code metadata}, a stage of the consumer of {@code segment} unless that is null, to the
     * description of a {@code BatchSort} and returns the sort's metadata. The rows of a sort with a payload, see
     * {@link #sortPayload}, are those of the payload's input, and the sort computes the payload for the rows it emits.
     */
    RecordMetadata sort(SortPlan sort, @Nullable PhysicalSegment segment, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators)
            throws SqlException {
        if (!sort.requiresSort()) {
            final int timestamp = PhysicalProperties.timestampIndex(sort);
            return metadata.getTimestampIndex() == timestamp ? metadata : sortedMetadata(sort, metadata);
        }
        final LimitPlan limit = sortLimit(sort);
        if (limit != null) {
            PhysicalLimit.checkBounds(limit);
        }
        final IntList keys = sortKeys(sort, metadata);
        final ProjectPlan payloadPlan = sortPayload(sort);
        final ObjList<PhysicalOperator<?>> payload = new ObjList<>(1);
        try {
            final RecordMetadata sorted = sortedMetadata(sort, payloadPlan != null ? projectAtOnce(payloadPlan, metadata, payload) : metadata);
            final PhysicalSortedInput.TieOrder ties = tieOrder(sort,
                    segment != null && ChainTraits.ofPhysical(operators).isKeepingRowIds() ? segment.rowIdScan() : null);
            // the first stage over the segment keeps the scan's rows by locator where the scan retains them
            operators.add(new PhysicalSort(metadata, keys, limit, inputOrder(sort), ties,
                    segment != null && operators.size() == 0 ? segment.getHandle() : null, payload.getQuiet(0), payloadPlan != null ? sorted : null));
            return sorted;
        } catch (Throwable th) {
            Misc.freeObjList(payload, th);
            throw th;
        }
    }

    /**
     * The rows of {@code rows} in the order of the sort, which their drivers collect and order, see {@code SortedInput}:
     * the drivers of the next segment read them and compute the payload of the sort, or one driver where the LIMIT keeps
     * few. Takes {@code rows}, unless it fails.
     */
    DriverRows sort(SortPlan sort, DriverRows rows) throws SqlException {
        final RecordMetadata metadata = rows.metadata();
        final IntList keys = sortKeys(sort, metadata);
        final LimitPlan limit = sortLimit(sort);
        if (limit != null) {
            PhysicalLimit.checkBounds(limit);
        }
        final int readers = limit != null && keepsFewRows(limit) ? 1 : rows.getDrivers();
        final ProjectPlan payloadPlan = sortPayload(sort);
        final ObjList<PhysicalOperator<?>> payload = new ObjList<>();
        PhysicalSegment collected = null;
        PhysicalSortedInput input = null;
        try {
            final RecordMetadata sorted = sortedMetadata(sort, payloadPlan != null ? projectAtOnce(payloadPlan, metadata, payload) : metadata);
            if (payloadPlan != null) {
                payload.getLast().show(explainPayload(payloadPlan));
            }
            final PhysicalSortedInput.TieOrder ties = tieOrder(sort, rows.rowIdScan());
            final ExplainNode partialNode = rows.getDrivers() == 1 ? null
                    : new ExplainNode(limit != null ? "Partial Top K" : "Partial Sort").workers(rows.getDrivers())
                    .output(payloadPlan != null ? payloadPlan.getChild().getOutput() : sort.getChild().getOutput());
            final ExplainNode node = generator.explainer.explain(sort).workers(readers);
            final PhysicalSortedInput.InputOrder inputOrder = inputOrder(sort);
            assert inputOrder == PhysicalSortedInput.InputOrder.NONE || rows.isOrdered() : "rows without an order come in that of a key";
            collected = rows.collectLocally();
            input = new PhysicalSortedInput(collected, metadata, keys, limit, inputOrder, ties, partialNode);
            collected = null;
            input.show(node);
            final DriverRows output = new DriverRows(generator, input, sort, sorted, readers, "restores sort order");
            input = null;
            output.getStages().addAll(payload);
            payload.clear();
            return output;
        } catch (Throwable th) {
            Misc.free(input, th);
            Misc.free(collected, th);
            Misc.freeObjList(payload, th);
            throw th;
        }
    }

    /**
     * Whether the drivers that put out the rows under the sort collect and order them. One driver sorts rows whose payload
     * no driver can compute.
     */
    boolean sortsInDrivers(SortPlan sort) {
        if (!sort.requiresSort()) {
            return false;
        }
        final ProjectPlan payload = sortPayload(sort);
        return payload == null || PlanRules.runsInDrivers(payload);
    }

    /**
     * Whether the sort restores the order of the last rows that a LIMIT reads as the first ones of the reversed sort, see
     * {@link SortPlan#isReversal}.
     */
    private boolean isRestoring(SortPlan sort) {
        if (!(LogicalPlans.skipProjects(sort.getChild()) instanceof LimitPlan limit) || !(limit.getChild() instanceof SortPlan reversal)
                || !reversal.isReversal() || reversal.getColumnIds().size() != sort.getColumnIds().size()) {
            return false;
        }
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            int columnId = sort.getColumnIds().getQuick(i);
            for (LogicalPlan plan = sort.getChild(); plan != limit && columnId >= 0; plan = plan.inputAt(0)) {
                columnId = LogicalPlans.orderSourceColumnId((ProjectPlan) plan, columnId);
            }
            final NullPlacement placement = sort.getNullPlacement(i);
            if (columnId != reversal.getColumnIds().getQuick(i) || sort.getDirections().getQuick(i) == reversal.getDirections().getQuick(i)
                    || reversal.getNullPlacement(i) != (placement != null ? placement.reverse() : null)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the input delivers the rows in the reverse of the order of the sort, and could as well deliver them in that
     * order: those of a table, or of its groups by time. The rows of a join, which reads its inputs one way, are sorted.
     */
    private boolean isReversed(SortPlan sort) {
        if (sort.getColumnIds().size() > 1 || sort.hasNullPlacement()) {
            return false;
        }
        final LogicalPlan input = sort.getChild();
        for (LogicalPlan plan = input; plan.inputCount() > 0; plan = plan.inputAt(0)) {
            if (plan.inputCount() > 1) {
                return false;
            }
        }
        final PhysicalProperties.ScanDirection reverse = sort.getDirections().getQuick(0) == SortDirection.DESCENDING
                ? PhysicalProperties.ScanDirection.FORWARD : PhysicalProperties.ScanDirection.BACKWARD;
        return PhysicalProperties.isOrdered(input, input.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0)), reverse, OrderProof.NONE);
    }

    /**
     * How the sort orders rows with equal keys: as they come, or by the ids that the scan gives its rows, which reach the sort
     * with {@code hasRowIds}, where the scan delivers the rows of a frame in another order. Rows that come in the reverse of the
     * order are read from the last one on, equal keys too, and a LIMIT keeps the first of these. A LIMIT that reads the last
     * rows as the first ones of the reversed sort gets those that stand at its places of the full order: these ties go the
     * other way round. The direction of a scan that serves the first key turns with the sort, so there they follow the table.
     * The rows of an input without an order of its own come as its drivers find them, so ties among the groups of a hash GROUP
     * BY by several drivers may differ from one execution to the next, as they do in legacy. Only a key that tells the rows
     * apart pages through these.
     * <p>
     * The order of equal keys is that of the legacy engine. Its ids count the frames that it filters, which it cuts for the
     * shared workers of the server, so over the filter of a backward scan the order depends on their number, as it does
     * there.
     */
    PhysicalSortedInput.TieOrder tieOrder(SortPlan sort, boolean hasRowIds) {
        if (isRestoring(sort)) {
            return reversedTies(sort);
        }
        final ScanPlan scan = hasRowIds ? sortedScan(sort) : null;
        final boolean hasIds = scan != null && (scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES || isIndexRead(scan.getAccessPath()));
        final boolean isBackward = hasIds && scan.getScanDirection() == SortDirection.DESCENDING;
        if (!isBackward && !(hasIds && (scan.getIndexOrder() == IndexOrder.KEY || scan.getIndexDirection() == SortDirection.DESCENDING))) {
            if (isReversed(sort)) {
                return reversedTies(sort);
            }
            if (hasIds && isFilteredTail(sort, scan)) {
                return PhysicalSortedInput.TieOrder.ofIds(false, sort.isReversal());
            }
            // another input that serves the first key turned already
            return PhysicalSortedInput.TieOrder.ofInput(sort.isReversal() && (hasIds || !isPresorted(sort)));
        }
        return PhysicalSortedInput.TieOrder.ofIds(isBackward && isServing(scan, sort), sort.isReversal());
    }

    /**
     * As {@link #tieOrder(SortPlan, boolean)}, where {@code scan}, whose rows reach the sort with their ids, see
     * {@link PhysicalSource#rowIdScan()}, or null without one, gives them the ids that the order reads.
     */
    private PhysicalSortedInput.TieOrder tieOrder(SortPlan sort, @Nullable PhysicalScanInput scan) {
        final PhysicalSortedInput.TieOrder ties = tieOrder(sort, scan != null);
        if (ties.hasRowIds()) {
            scan.trackFrameRows(ReadPathPolicy.Reason.SCAN_FRAMES);
            if (tiesFollowPartitions(sort)) {
                scan.fixFrames();
            }
            final LimitPlan limit = limitUnder(sort);
            if (limit != null && limit.getHi() != null) {
                scan.fixEnd();
            }
        }
        return ties;
    }

    /**
     * Whether a LIMIT may pass the last rows of {@code scan} that a filter keeps to the sort. The legacy engine reads these
     * from the other end of the table and counts the frames from there, where the LIMIT has one bound; the ids are then those
     * of the tail, see {@link MorselScan#openTail}.
     */
    private static boolean isFilteredTail(SortPlan sort, ScanPlan scan) {
        final LimitPlan limit = limitUnder(sort);
        if (limit == null || limit.getHi() != null || scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES
                || limit.getLo() instanceof ConstantExpression lo && LogicalPlans.limitValue(lo) >= 0) {
            return false;
        }
        if (scan.getResidual() != null) {
            return true;
        }
        for (LogicalPlan node = limit.getChild(); node != null && node != scan; node = node.inputAt(0)) {
            if (node instanceof FilterPlan) {
                return true;
            }
        }
        return false;
    }

    /**
     * The LIMIT whose rows the sort orders, as far as filters, projections and elided sorts between the two pass them on, or null.
     */
    private static @Nullable LimitPlan limitUnder(SortPlan sort) {
        LogicalPlan input = sort.getChild();
        while (input instanceof FilterPlan || input instanceof ProjectPlan
                || input instanceof SortPlan child && child.getAlgorithm() != null && child.getAlgorithm().isInputOrder()) {
            input = input.inputAt(0);
        }
        return input instanceof LimitPlan limit ? limit : null;
    }

    /**
     * Whether the first key of the sort chose the direction of {@code scan}, whose rows it sorts.
     */
    private static boolean isServing(ScanPlan scan, SortPlan sort) {
        for (LogicalPlan input = sort.getChild(); input != scan; input = input.inputAt(0)) {
            // a LIMIT holds the direction of the scan
            if (input instanceof LimitPlan) {
                return false;
            }
        }
        return isPresorted(sort);
    }

    /**
     * How the plan proves that the rows of the input come by the first key of the sort, when that key is an 8-byte
     * fixed-width type compatible with {@link io.questdb.griffin.batch.kernel.NativeOrderBy#FLAG_IS_PRESORTED}.
     */
    private static PhysicalSortedInput.InputOrder inputOrder(SortPlan sort) {
        if (sort.getNullPlacement(0) != null) {
            return PhysicalSortedInput.InputOrder.NONE;
        }
        final LogicalPlan input = sort.getChild();
        final int keyIndex = input.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0));
        if (keyIndex < 0 || !isPresortedKeyType(input.getOutput().getColumnType(keyIndex))) {
            return PhysicalSortedInput.InputOrder.NONE;
        }
        final PhysicalProperties.ScanDirection order = PhysicalProperties.orderOf(input, keyIndex, OrderProof.NONE);
        if (order == PhysicalProperties.ScanDirection.OTHER) {
            return PhysicalSortedInput.InputOrder.NONE;
        }
        return order == PhysicalProperties.ScanDirection.of(sort.getDirections().getQuick(0))
                ? PhysicalSortedInput.InputOrder.SORTED : PhysicalSortedInput.InputOrder.REVERSED;
    }

    private static boolean isPresortedKeyType(int columnType) {
        final int tag = ColumnType.tagOf(columnType);
        return tag == ColumnType.LONG || tag == ColumnType.TIMESTAMP || tag == ColumnType.DATE;
    }

    /**
     * Whether the plan proves that the input delivers the order of the first key, so that a LIMIT may end it early.
     */
    private static boolean isPresorted(SortPlan sort) {
        return PhysicalProperties.isTimestampOrdered(sort, OrderProof.NONE);
    }

    /**
     * The keys of the sort in the rows it sorts, see {@link SortColumn}, which {@code metadata} describes.
     */
    private IntList sortKeys(SortPlan sort, RecordMetadata metadata) throws SqlException {
        final int keyCount = sort.getColumnIds().size();
        final IntList keys = new IntList(keyCount);
        final ProjectPlan payload = sortPayload(sort);
        for (int i = 0; i < keyCount; i++) {
            final int index = sortInputColumn(sort, i, payload);
            final boolean isDesc = sort.getDirections().getQuick(i) == SortDirection.DESCENDING;
            final NullPlacement placement = sort.getNullPlacement(i);
            keys.add(placement != null
                    ? SortColumn.encode(index, isDesc, placement == NullPlacement.FIRST)
                    : SortColumn.encode(index, isDesc));
        }
        // the binder lets some types that do not compare through, and legacy rejects them as it compiles the comparator
        RecordComparatorCompiler.validateKeyTypes(metadata, keys);
        return keys;
    }

    /**
     * The order of ties that is the reverse of the one in which the rows come.
     */
    private PhysicalSortedInput.TieOrder reversedTies(SortPlan sort) {
        // a LIMIT keeps the first rows of the order, those that come last, and does not read the others
        return sortLimit(sort) == null ? PhysicalSortedInput.TieOrder.MIRRORED : PhysicalSortedInput.TieOrder.ofInput(true);
    }

    private static RecordMetadata sortedMetadata(SortPlan sort, RecordMetadata metadata) {
        final GenericRecordMetadata sorted = GenericRecordMetadata.copyOfNew(metadata);
        sorted.setTimestampIndex(PhysicalProperties.timestampIndex(sort));
        return sorted;
    }

    /**
     * The highest chain position of the stages that evaluate with an order-sensitive projection at {@code bottom}, row
     * by row: the filters and projections above it, which read its values lazily, and the LIMITs below the first filter,
     * which keep or skip rows whatever the projections compute. {@code bottom} when the chain there has none.
     */
    int orderSensitiveTop(int bottom, int base, boolean hasDeferredInput) {
        final LogicalPlan start = state.chain.getQuick(bottom);
        if (start instanceof ProjectPlan startProject && isSortPayload(startProject)) {
            return bottom;
        }
        if (!hasDeferredInput && !hasUnstableStage(start)) {
            return bottom;
        }
        int top = bottom;
        boolean hasFilter = start instanceof FilterPlan;
        boolean hasProjection = hasDeferredInput || start instanceof ProjectPlan;
        for (int i = bottom - 1; i >= base; i--) {
            if (state.hasLevel4RuntimeFilters(state.chain.getQuick(top))) {
                break;
            }
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof FilterPlan) {
                hasFilter = true;
            } else if (plan instanceof ProjectPlan project) {
                if (isSortPayload(project)) {
                    break;
                }
                hasProjection = true;
            } else if (!(plan instanceof LimitPlan && !hasFilter)) {
                break;
            }
            top = i;
        }
        return hasProjection ? top : bottom;
    }

    /**
     * Lowers the order-sensitive projection at {@code bottom} and the stages up to {@code top} that evaluate with it.
     * The LIMITs go first: below the projections, they skip rows as legacy's cursors skip them, without computing
     * them. The filters and projections become one {@code BatchLazyProjection}, which computes a value of
     * the order-sensitive projection when a stage first reads it, as legacy does.
     */
    RecordMetadata lowerOrderSensitive(int bottom, int top, @Nullable ScanPlan scan, @Nullable PhysicalSegment segment,
                                       RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators, boolean hasLazyStage)
            throws SqlException {
        for (int i = bottom - 1; i >= top; i--) {
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof LimitPlan) {
                metadata = lower(plan, scan, segment, metadata, operators, true);
            } else {
                hasLazyStage = true;
            }
        }
        if (!hasLazyStage) {
            return lower(state.chain.getQuick(bottom), scan, segment, metadata, operators, true);
        }
        // the projections and filters bottom up, which the lazy projection evaluates unless it elides a projection
        final ObjList<LogicalPlan> steps = new ObjList<>();
        // the expressions the projection initializes when it opens
        final ObjList<BoundExpression> evaluated = new ObjList<>();
        boolean waitsForWal = false;
        for (int i = bottom; i >= top; i--) {
            final LogicalPlan plan = state.chain.getQuick(i);
            if (plan instanceof ProjectPlan project) {
                waitsForWal |= hasWalWait(project);
                evaluated.addAll(project.getExpressions());
                steps.add(plan);
            } else if (plan instanceof FilterPlan filter) {
                waitsForWal |= SqlExecutionRequirements.requiresLiveWalProgress(filter.getPredicate());
                evaluated.add(filter.getPredicate());
                steps.add(plan);
            }
        }
        // the labels of the steps the lazy projection evaluates, bottom up, which it shows in EXPLAIN
        final ObjList<ExplainNode> stepNodes = new ObjList<>();
        final boolean isOpenWaiting = BatchOpen.canSuspend(evaluated);
        final PhysicalLazyProjection.StepObserver explainStep = step -> stepNodes.add(generator.explainer.explain(step));
        final PhysicalLazyProjection lazy = lazyProjection(steps, metadata, waitsForWal, isOpenWaiting,
                !waitsForWal && generator.feedsResult(state.chain.getQuick(top)), explainStep, operators);
        for (int i = 0, n = stepNodes.size(); i < n; i++) {
            lazy.show(stepNodes.getQuick(i));
        }
        if (stepNodes.size() > 1) {
            stepNodes.getQuick(0).note("computes each value when an operation above it first reads it");
        }
        return lazy.getMetadata();
    }

    /**
     * The unordered {@code LIMIT} directly above an aggregated {@link AggregatePlan}, through nothing but unshared
     * projections without Level-4 runtime filters, eligible for probe-only admission capping, or null.
     */
    @Nullable LimitPlan aggregateGroupLimit(AggregatePlan aggregate) {
        if (aggregate.getAggregates().size() == 0
                || aggregate.hasGroupingSets()
                || aggregate.isSingleGroup()
                || aggregate.getStreamKeyIndex() >= 0
                || BatchAggregatePlanner.canStream(aggregate)
                || generator.aggregates.needsSort(aggregate, false)
                || generator.sharedResults.isProducer(aggregate)
                || state.hasLevel4RuntimeFilters(aggregate)) {
            return null;
        }
        for (int i = state.chainBase, n = state.chain.size(); i < n; i++) {
            if (state.chain.getQuick(i) instanceof LimitPlan limit
                    && !BatchOpen.canSuspend(limit.getLo(), limit.getHi())
                    && !PlanRules.readsSubquery(limit.getLo())
                    && (limit.getHi() == null || !PlanRules.readsSubquery(limit.getHi()))
                    && reachesAggregateThroughPlainProjects(limit.getChild(), aggregate)) {
                return limit;
            }
        }
        return null;
    }

    private boolean reachesAggregateThroughPlainProjects(LogicalPlan plan, AggregatePlan aggregate) {
        LogicalPlan current = plan;
        while (current instanceof ProjectPlan project) {
            if (generator.sharedResults.isProducer(project) || state.hasLevel4RuntimeFilters(project)) {
                return false;
            }
            current = project.getChild();
        }
        return current == aggregate;
    }

    /**
     * The LIMIT that reads the groups of {@code aggregate}, a GROUP BY without aggregates in no particular order, through
     * nothing but projections, or null. Only small forward first-N limits (or runtime-bound page limits) route to early-exit
     * {@code BatchDistinct}; negative and large constant limits fall through to parallel {@code HashGroups} + {@code BatchLimit}.
     */
    @Nullable LimitPlan groupLimit(AggregatePlan aggregate) {
        if (aggregate.getAggregates().size() > 0 || aggregate.hasGroupingSets() || aggregate.isSingleGroup() || aggregate.getStreamKeyIndex() >= 0) {
            return null;
        }
        for (int i = state.chainBase, n = state.chain.size(); i < n; i++) {
            if (state.chain.getQuick(i) instanceof LimitPlan limit && LogicalPlans.skipProjects(limit.getChild()) == aggregate
                    && isBoundedGroupLimit(limit)
                    && !BatchOpen.canSuspend(limit.getLo(), limit.getHi()) && !PlanRules.readsSubquery(limit.getLo())
                    && (limit.getHi() == null || !PlanRules.readsSubquery(limit.getHi()))) {
                return limit;
            }
        }
        return null;
    }

    private static boolean isBoundedGroupLimit(LimitPlan limit) {
        final LimitBounds.Values bounds = constantBounds(limit);
        return bounds == null || bounds.isFirstN() && bounds.getHi() <= MAX_GROUP_LIMIT;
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
