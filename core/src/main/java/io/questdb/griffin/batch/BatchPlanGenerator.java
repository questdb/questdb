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


import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.InstantiatedIntervalBounds;
import io.questdb.griffin.IntervalAnalysis;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.BatchAggregatePlanner.FusionInput;
import io.questdb.griffin.batch.BatchSetPlanner.SetScan;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import java.io.Closeable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.BatchRuntime.executionDriverCount;
import static io.questdb.griffin.batch.PlanRules.firstUnstable;
import static io.questdb.griffin.batch.PlanRules.hasDynamicSymbol;
import static io.questdb.griffin.batch.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.PlanRules.isEmptiedFilter;
import static io.questdb.griffin.batch.PlanRules.isEmpty;
import static io.questdb.griffin.batch.PlanRules.isGate;
import static io.questdb.griffin.batch.PlanRules.requiresLiveGetters;

public final class BatchPlanGenerator {
    final BytecodeAssembler asm = new BytecodeAssembler();
    final CairoConfiguration configuration;
    final OutputSchema emptySchema = new OutputSchema();
    final ObjList<BoundExpression> conjuncts = new ObjList<>();
    final BoundExpressionRewriter expressionRewriter;
    final FunctionInstantiator functionInstantiator;
    final TableFunctionSources functionSources;
    // the analysis of the runtime intervals of a scan that EXPLAIN shows, see BatchPlanExplainer#runtimeIntervalsText
    final IntervalAnalysis intervalAnalysis;
    final InstantiatedIntervalBounds intervalBounds;
    final IntervalExtractor intervals;
    final CairoConfiguration mapConfiguration;
    final PlanTables planTables;
    final LogicalPlanPrinter printer = new LogicalPlanPrinter();
    final StringSink sink = new StringSink();
    final StringSink timestampSink = new StringSink();
    // the state of the generation, which the planners below take as they construct
    final GenerationState state = new GenerationState();
    // the planners keep no state of their own: they read and write the generation state of this generator
    final BatchAggregatePlanner aggregates = new BatchAggregatePlanner(this);
    final BatchPlanExplainer explainer = new BatchPlanExplainer(this);
    final BatchJoinPlanner joins = new BatchJoinPlanner(this);
    final LiveViewStages liveViews = new LiveViewStages(this);
    final BatchOperatorLowering lowering = new BatchOperatorLowering(this);
    final BatchSegmentPlanner segments = new BatchSegmentPlanner(this);
    final BatchSetPlanner sets = new BatchSetPlanner(this);
    final TimeSeriesJoinPlanner timeSeriesJoins = new TimeSeriesJoinPlanner(this);
    // the delivery of each plan's output where parallel drivers produce it, from what its consumer reads
    final DeliveryPlanning deliveries = new DeliveryPlanning();
    // the compiled filters of the predicates the generation compiled, which its filters share
    final CompiledPredicates compiledPredicates = new CompiledPredicates(this);
    // the rows that several consumers read, which the generation computes once
    final SharedResults sharedResults = new SharedResults(this);
    // the sub-queries of the plan the generator describes or builds an execution of
    final SubqueryCatalog subqueries = new SubqueryCatalog(this);
    LogicalPlan deferredResultStage;
    boolean hasExternalDataSource;
    boolean hasUnstableUpdateSet;
    // the result feeds a table writer, which reads only the text of its SYMBOL columns
    boolean isTableWriterResult;
    // how the scans of the plan the generator describes read their tables
    ReadPathPolicy readPaths;
    ScanPlan requiredRowIdScan;
    // the cache of the plan being generated; live view input stages and their sub-queries compile with none
    @Nullable BatchArtifactCache artifacts;
    // the plan or one of its sub-queries runs a JIT-compiled filter
    boolean hasCompiledFilter;
    // every scan the generation read builds for each execution, see ScanDescriptor#buildsEachExecution
    boolean isReusable;
    // the table the UPDATE the generator describes writes, whose filters compile only under WAL application
    TableToken updateTable;
    private ObjList<AbstractPartitionFrameCursorFactory> tableScans;
    // the assignments of the UPDATE the generator describes, see #update
    private @Nullable UpdateAssignments assignments;
    // the frames of the reads of tables the plan proves empty, which a sub-query shares with its parent, as tableScans
    private ObjList<PartitionFrameCursorFactory> emptyReads;

    public BatchPlanGenerator(
            CairoConfiguration configuration,
            FunctionInstantiator functionInstantiator,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            PlanTables planTables
    ) {
        this.configuration = configuration;
        // legacy structure caps are not carried: the query memory limit bounds the maps of the batch engine
        this.mapConfiguration = new CairoConfigurationWrapper(configuration) {
            @Override
            public int getSqlMapMaxResizes() {
                return Integer.MAX_VALUE;
            }
        };
        this.functionInstantiator = functionInstantiator;
        this.functionSources = functionSources;
        this.expressionRewriter = expressionRewriter;
        this.planTables = planTables;
        this.intervalBounds = new InstantiatedIntervalBounds(functionInstantiator, true);
        this.intervals = new IntervalExtractor(configuration);
        this.intervalAnalysis = new IntervalAnalysis(configuration);
    }

    public void compileLiveViewStages(WindowPlan window, @Nullable ProjectPlan output, BatchLiveViewWindowFactory stage,
                                      SqlExecutionContext context) throws SqlException {
        // the stages belong to no plan: they build the operators of the live view at once
        state.begin(new ExecutionScope(executionDriverCount(context), null, asm, compiledPredicates, functionInstantiator, context, new ObjList<>(),
                new ObjList<>()));
        try {
            liveViews.compile(window, output, stage);
        } finally {
            state.end();
        }
    }

    /**
     * {@code isTableWriterResult}: the result feeds a table writer, which reads only the text of its SYMBOL columns, as
     * INSERT ... SELECT and CREATE TABLE AS SELECT do. {@code isPageFrameRead}: the consumer of the plan reads the page
     * frames of its scan, see {@link SqlExecutionContext#isPageFrameRead()}, which the scan then reads through mapped
     * pages rather than explicit reads, see {@link ReadPathPolicy}. {@code artifacts}: the cache of the plan the
     * generation belongs to, through which it compiles JIT filters and defines classes.
     */
    public RecordCursorFactory generate(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            boolean isTableWriterResult,
            boolean isPageFrameRead,
            BatchArtifactCache artifacts
    ) throws SqlException {
        this.isTableWriterResult = isTableWriterResult;
        this.readPaths = new ReadPathPolicy(configuration, isPageFrameRead, executionContext.isPartitionFormatChangeTolerated());
        try {
            return generate(root, executionContext, null, artifacts, null);
        } finally {
            this.isTableWriterResult = false;
            this.readPaths = null;
        }
    }

    /**
     * Builds another execution of a prepared plan: instantiates the descriptors of {@code plan} when they are reusable,
     * see {@link BatchPlan#isReusable()}, and otherwise, for a plan whose scan builds once, see
     * {@link ScanDescriptor#buildsEachExecution}, generates the plan again, as
     * {@link #generate(LogicalPlan, SqlExecutionContext, boolean, boolean, BatchArtifactCache)} generates it, and keeps
     * only the execution.
     */
    public BatchExecution generateExecution(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            boolean isTableWriterResult,
            boolean isPageFrameRead,
            BatchArtifactCache artifacts,
            BatchPlan plan
    ) throws SqlException {
        if (!plan.isReusable()) {
            return ((BatchRecordCursorFactory) generate(root, executionContext, isTableWriterResult, isPageFrameRead, artifacts)).takeFirstExecution();
        }
        begin(executionContext, artifacts, null);
        subqueries.ofPlans(plan.getSubqueryPlans());
        BatchExecution execution = null;
        Throwable failure = null;
        try {
            execution = plan.instantiate(state.scope());
            execution.shareTableSnapshots(tableScans);
            execution.setWalTargets(functionInstantiator.takeWalTargets());
            return execution;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            end(true, failure, execution);
        }
    }

    /**
     * The sub-query {@code subquery} of the plan whose execution {@code parent} builds, which shares the parent's
     * artifact cache, or of the live view input stages {@code parent} compiles. The first consumer adopts its prepared
     * factory and later consumers instantiate the reusable child plan.
     */
    public RecordCursorFactory generate(Subquery subquery, SqlExecutionContext executionContext, BatchPlanGenerator parent) throws SqlException {
        return generate(subquery, executionContext, parent, false);
    }

    /**
     * The sub-query {@code subquery}, as {@link #generate(Subquery, SqlExecutionContext, BatchPlanGenerator)} generates
     * it. With {@code isPageFrameRead}, its consumer reads the page frames of its scan, see
     * {@link SqlExecutionContext#isPageFrameRead()}, which the sub-query then reads through mapped pages rather than
     * explicit reads, see {@link ReadPathPolicy}.
     */
    public RecordCursorFactory generate(Subquery subquery, SqlExecutionContext executionContext, BatchPlanGenerator parent, boolean isPageFrameRead)
            throws SqlException {
        final BatchRecordCursorFactory prepared = parent.subqueries.takePrepared(subquery, isPageFrameRead);
        if (prepared != null) {
            return prepared;
        }
        final SubqueryPlan plan = parent.subqueries.describedSubquery(subquery.getRoot(), isPageFrameRead);
        return plan != null ? instantiateSubquery(plan, executionContext, parent)
                : generateChild(subquery, executionContext, parent, isPageFrameRead, null);
    }

    /** Generates the child before its consumer is instantiated, sharing the containing statement's EXPLAIN numbers. */
    public BatchRecordCursorFactory prepareSubquery(Subquery subquery, SqlExecutionContext context, BatchPlanGenerator parent, boolean pageFrames)
            throws SqlException {
        return generateChild(subquery, context, parent, pageFrames, parent.printer);
    }

    private BatchRecordCursorFactory generateChild(Subquery subquery, SqlExecutionContext context, BatchPlanGenerator parent, boolean pageFrames,
                                                   @Nullable LogicalPlanPrinter enclosing) throws SqlException {
        readPaths = new ReadPathPolicy(configuration, pageFrames, context.isPartitionFormatChangeTolerated());
        try {
            return generate(subquery.getRoot(), context, parent, parent.artifacts, enclosing);
        } finally {
            readPaths = null;
        }
    }

    private BatchRecordCursorFactory generate(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            @Nullable BatchPlanGenerator parent,
            @Nullable BatchArtifactCache artifacts,
            @Nullable LogicalPlanPrinter enclosing
    ) throws SqlException {
        final BatchTestHooks.CompileObserver observer = executionContext.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onGenerate();
        }
        final boolean ownsSnapshots = begin(executionContext, artifacts, parent);
        BatchRecordCursorFactory factory = null;
        Throwable failure = null;
        try {
            factory = generateFactory(root, executionContext, enclosing);
            if (ownsSnapshots) {
                factory.shareTableSnapshots(tableScans);
                factory.setWalTargets(functionInstantiator.takeWalTargets());
            }
            return factory;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            end(ownsSnapshots, failure, factory);
        }
    }

    /**
     * Builds the sub-query from its plan {@code plan} for the execution of the plan {@code parent} builds, which records
     * the first execution it builds from the plan, the one its EXPLAIN samples.
     */
    private BatchRecordCursorFactory instantiateSubquery(SubqueryPlan plan, SqlExecutionContext executionContext, BatchPlanGenerator parent)
            throws SqlException {
        final boolean ownsSnapshots = begin(executionContext, parent.artifacts, parent);
        assert !ownsSnapshots : "the sub-query of an execution reads its tables under the execution's snapshots";
        subqueries.ofPlans(plan.getPlan().getSubqueryPlans());
        BatchRecordCursorFactory subquery = null;
        Throwable failure = null;
        try {
            subquery = plan.instantiate(state.scope());
            final BatchExecution sample = subquery.firstExecution;
            parent.state.scope().shared(plan.getSampledExecution(), () -> sample);
            return subquery;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            end(false, failure, subquery);
        }
    }

    /**
     * Starts building an execution, the first of a plan the generator describes or a later one of a prepared plan, with
     * the code of {@code artifacts}; returns whether the execution owns the snapshots of the tables it reads, which a
     * sub-query shares with the plan of {@code parent}.
     */
    private boolean begin(SqlExecutionContext executionContext, @Nullable BatchArtifactCache artifacts, @Nullable BatchPlanGenerator parent) {
        this.artifacts = artifacts;
        asm.setDefinedClasses(artifacts != null ? artifacts.classes() : null);
        final boolean ownsSnapshots = parent == null || parent.tableScans == null;
        tableScans = ownsSnapshots ? new ObjList<>() : parent.state.scope().getTableScans();
        emptyReads = ownsSnapshots ? new ObjList<>() : parent.state.scope().getEmptyReads();
        state.begin(new ExecutionScope(executionDriverCount(executionContext), artifacts, asm, compiledPredicates, functionInstantiator, executionContext,
                tableScans, emptyReads));
        return ownsSnapshots;
    }

    /** Transfers the result to the caller only after all temporary planning resources have been released. */
    private void end(boolean ownsSnapshots, @Nullable Throwable primary, @Nullable Closeable result) {
        if (ownsSnapshots) {
            functionInstantiator.takeWalTargets();
        }
        Throwable failure = primary;
        try {
            state.end();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        try {
            compiledPredicates.clear();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = subqueries.clear(failure);
        assignments = null;
        tableScans = null;
        emptyReads = null;
        asm.setDefinedClasses(null);
        this.artifacts = null;
        if (failure != null) {
            Misc.free(result, failure);
            if (primary == null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    /**
     * A nested child shares its enclosing SQL printer's sub-query numbers.
     */
    private BatchRecordCursorFactory generateFactory(LogicalPlan root, SqlExecutionContext executionContext, @Nullable LogicalPlanPrinter enclosing)
            throws SqlException {
        state.chain.clear();
        state.plan(Parallelism.of(executionContext));
        hasCompiledFilter = false;
        hasExternalDataSource = false;
        isReusable = true;
        printer.of(root, enclosing);
        deliveries.plan(root);
        final ProjectPlan set = root instanceof ProjectPlan project && LogicalPlans.hasUpdateScan(project) ? project : null;
        hasUnstableUpdateSet = set != null && firstUnstable(set.getExpressions()) != null;
        updateTable = null;
        TableToken rowIdTable = null;
        assignments = null;
        final ObjList<SubqueryPlan> describedSubqueries = new ObjList<>();
        subqueries.ofPlans(describedSubqueries);
        final Subplan subplan;
        try {
            subqueries.preparePlan(root);
            if (LogicalPlans.hasRowIdScan(root)) {
                LogicalPlan input = root;
                while (input instanceof ProjectPlan || input instanceof FilterPlan) {
                    input = input.inputAt(0);
                }
                // the rows of any other result are not the rows of the scan: as legacy's, its factory keeps no row ids
                if (input instanceof ScanPlan scan && scan.isRowIdKept()
                        && scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getScanDirection() != SortDirection.DESCENDING) {
                    requiredRowIdScan = scan;
                    rowIdTable = scan.getTableToken();
                }
            }
            sharedResults.collectSharedReads(root);
            if (set != null) {
                subplan = update(set);
            } else {
                if (root instanceof ProjectPlan || root instanceof FilterPlan || root instanceof LimitPlan) {
                    deferredResultStage = root;
                }
                subplan = requiresLiveGetters(root) ? deferredInput(root, true) : subplan(root);
            }
        } catch (Throwable th) {
            Misc.freeObjList(describedSubqueries, th);
            throw th;
        } finally {
            deferredResultStage = null;
            requiredRowIdScan = null;
            deliveries.clear();
            sharedResults.clear();
        }
        final RecordMetadata metadata = subplan.metadata();
        final ObjList<String> notes = new ObjList<>();
        int scanDirection = RecordCursorFactory.SCAN_DIRECTION_FORWARD;
        final BatchPlan plan;
        try {
            assert subqueries.isShown() : "sub-query generated where no operation can show it";
            if (set == null) {
                final PhysicalProperties.ScanDirection direction = PhysicalProperties.scanDirection(root);
                if (metadata.getTimestampIndex() >= 0) {
                    notes.add("output ordered by " + metadata.getColumnName(metadata.getTimestampIndex())
                            + (direction == PhysicalProperties.ScanDirection.BACKWARD ? " desc" : ""));
                }
                if (direction != PhysicalProperties.ScanDirection.UNKNOWN) {
                    scanDirection = direction.factoryDirection();
                }
            }
            final boolean isFrameCapable = set == null && PhysicalProperties.supportsPageFrameCursor(root) == PhysicalProperties.Capability.YES;
            if (isFrameCapable && subplan.pipeline().getBareSource() instanceof SegmentDescriptor segment) {
                readPaths.servePageFrames(segment.getReadPath());
            }
            plan = new BatchPlan(subplan.pipeline(), subplan.node(), isFrameCapable, assignments, state.adaptiveIndexes, describedSubqueries, isReusable);
        } catch (Throwable th) {
            Misc.freeObjList(describedSubqueries, th);
            Misc.free(subplan.pipeline(), th);
            throw th;
        }
        return newFactory(metadata, plan, notes, scanDirection, set != null ? updateTable : rowIdTable);
    }

    /**
     * The factory of {@code plan}, which it takes on success or failure, with the plan's first execution, which the
     * session that compiles the plan instantiates.
     */
    private BatchRecordCursorFactory newFactory(RecordMetadata metadata, BatchPlan plan, ObjList<String> notes, int scanDirection,
                                                @Nullable TableToken updateTable) throws SqlException {
        final BatchExecution first;
        try {
            first = plan.instantiate(state.scope());
        } catch (Throwable th) {
            Misc.free(plan, th);
            throw th;
        }
        try {
            return new BatchRecordCursorFactory(metadata, plan, first, notes, scanDirection, updateTable, hasExternalDataSource, hasCompiledFilter);
        } catch (Throwable th) {
            Misc.free(first, th);
            Misc.free(plan, th);
            throw th;
        }
    }

    /**
     * The rows of an UPDATE, whose assignments {@link #assignments} describes; the description builds their functions
     * for the plan's first execution.
     */
    private Subplan update(ProjectPlan set) throws SqlException {
        final Subplan input = subplan(set.getChild());
        try {
            assert updateTable != null;
            final UpdateAssignments described = new UpdateAssignments(set, input.metadata());
            described.describe(state.scope());
            assignments = described;
            final ExplainNode node = subqueries.withSubqueries(new ExplainNode("Update").table(updateTable.getTableName())
                    .detail("set", printer.projectionText(set)).output(set.getOutput()), set).child(input.node());
            return new Subplan(input.pipeline(), described.getMetadata(), node);
        } catch (Throwable th) {
            Misc.free(input.pipeline(), th);
            throw th;
        }
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} into operators over the source, as one pipeline that owns
     * the source and the operators, on success or failure.
     */
    Subplan pipeline(SourceDescriptor<?> source, RecordMetadata metadata, ExplainNode node, int base, int top,
                     @Nullable ScanPlan scan, @Nullable SegmentDescriptor segment, ObjList<OperatorDescriptor<?>> operators,
                     ObjList<ExplainNode> explained) throws SqlException {
        return pipeline(source, metadata, node, base, top, scan, segment, operators, explained, false);
    }

    /**
     * {@code segment}: the source, when it is a driver segment that the stages may read, or null.
     */
    Subplan pipeline(SourceDescriptor<?> source, RecordMetadata metadata, ExplainNode node, int base, int top,
                     @Nullable ScanPlan scan, @Nullable SegmentDescriptor segment, ObjList<OperatorDescriptor<?>> operators,
                     ObjList<ExplainNode> explained, boolean distributeGroups) throws SqlException {
        assert segment == null || segment == source;
        try {
            for (int i = top; i >= base; i--) {
                final boolean hasUnionProjection = i == top && operators.size() == 0 && source.hasDeferredProjection();
                final int groupTop = lowering.orderSensitiveTop(i, base, hasUnionProjection);
                final LogicalPlan stage = state.chain.getQuick(i);
                final boolean deferResult = (groupTop < i || stage instanceof ProjectPlan)
                        && hasUnstableStage(stage) && feedsResult(state.chain.getQuick(groupTop));
                final Fusion distinctFusion;
                final Fusion partitioned;
                if (groupTop < i || hasUnionProjection || deferResult) {
                    metadata = lowering.lowerOrderSensitive(i, groupTop, scan, segment, metadata, operators, explained, hasUnionProjection || deferResult);
                    i = groupTop;
                    distributeGroups = false;
                } else if (stage instanceof DistinctPlan distinct && distinct.getAlgorithm() == DistinctPlan.Algorithm.HASH
                        && i > base && !hasDynamicSymbol(distinct.getOutput()) && state.parallelism().isParallel()
                        && (distinctFusion = Fusion.choose(state.chain.getQuick(i - 1), FusionInput.UNORDERED_LANES)) != null) {
                    final int drivers = state.parallelism().getDrivers();
                    final BatchSetFilter.Layout layout = BatchSetFilter.layout(mapConfiguration, asm, metadata, SetOperationKind.UNION);
                    final BatchSetDirectory.Descriptor directory = new BatchSetDirectory.Descriptor(layout, metadata.getColumnCount(), SetOperationKind.UNION);
                    final Handle<ObjList<BatchPartialAggregate>> partials = new Handle<>("partial aggregates");
                    final PipelineDescriptor input = PipelineDescriptor.of(source, operators);
                    source = null;
                    operators = new ObjList<>();
                    // the lanes of a fan-out over the input, one for each driver
                    source = sets.setSegment(input, metadata, directory, distinctFusion, partials);
                    explained.add(explainer.explain(distinct).workers(drivers).note("workers share hash partitions"));
                    metadata = distinctFusion.finish(aggregates, metadata, operators, explained, partials, drivers, false);
                    scan = null;
                    segment = null;
                    distributeGroups = false;
                    i--;
                } else if (distributeGroups && state.parallelism().isParallel()
                        && (partitioned = Fusion.choose(stage, FusionInput.ORDERED_ROWS)) != null) {
                    metadata = partitioned.finish(aggregates, metadata, operators, explained, null, 0, false);
                    distributeGroups = false;
                } else {
                    metadata = lowering.lower(stage, scan, segment, metadata, operators, explained);
                }
            }
            for (int i = 0, n = explained.size(); i < n; i++) {
                node = explained.getQuick(i).child(node);
            }
            return new Subplan(PipelineDescriptor.of(source, operators), metadata, node);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            throw th;
        }
    }

    boolean feedsResult(LogicalPlan stage) {
        LogicalPlan plan = deferredResultStage;
        while (plan != stage && plan instanceof LimitPlan limit && !isSortLimit(limit)) {
            plan = limit.getChild();
        }
        return plan == stage;
    }

    Subplan deferredInput(LogicalPlan plan, boolean result) throws SqlException {
        final ObjList<LogicalPlan> stages = new ObjList<>();
        LogicalPlan leaf = plan;
        boolean hasComputedProjection = false;
        ProjectPlan resultProjection = null;
        while (!sharedResults.isShared(leaf)) {
            if (leaf instanceof ProjectPlan project) {
                hasComputedProjection |= LogicalPlans.isComputedProjection(project);
                if (result && resultProjection == null) {
                    resultProjection = project;
                }
            } else if (!(leaf instanceof LimitPlan limit) || isSortLimit(limit)) {
                break;
            }
            stages.add(leaf);
            leaf = leaf.inputAt(0);
        }
        final boolean deferStage = result && (leaf instanceof SetOperationPlan || leaf instanceof FilterPlan);
        if (!hasComputedProjection && !deferStage) {
            return subplan(plan);
        }
        final LogicalPlan previous = deferredResultStage;
        Subplan input;
        try {
            if (deferStage) {
                deferredResultStage = leaf;
            }
            input = subplan(leaf);
        } finally {
            deferredResultStage = previous;
        }
        for (int i = stages.size() - 1; i >= 0; i--) {
            final LogicalPlan stage = stages.getQuick(i);
            if (stage instanceof ProjectPlan project) {
                input = deferredProjection(project, input, project != resultProjection);
            } else {
                final LimitPlan limit = (LimitPlan) stage;
                final ObjList<OperatorDescriptor<?>> operators = new ObjList<>(1);
                try {
                    operators.add(lowering.limit(limit, null, input.metadata(), operators));
                    final ExplainNode node = explainer.explain(limit).child(input.node());
                    input = new Subplan(PipelineDescriptor.of(input.pipeline(), operators), input.metadata(), node);
                } catch (Throwable th) {
                    Misc.freeObjList(operators, th);
                    Misc.free(input.pipeline(), th);
                    throw th;
                }
            }
        }
        return input;
    }

    Subplan deferredProjection(ProjectPlan project, Subplan base, boolean memoize) throws SqlException {
        final ObjList<OperatorDescriptor<?>> operators = new ObjList<>(1);
        try {
            final ObjList<LogicalPlan> steps = new ObjList<>(1);
            steps.add(project);
            final boolean waitsForWal = hasWalWait(project);
            final LazyProjectionDescriptor projection = new LazyProjectionDescriptor(steps, base.metadata(), memoize, waitsForWal,
                    waitsForWal, !waitsForWal, null);
            operators.add(projection);
            projection.describe(state.scope());
            final ExplainNode node = explainer.explain(project).child(base.node());
            return new Subplan(PipelineDescriptor.of(base.pipeline(), operators), projection.getMetadata(), node);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(base.pipeline(), th);
            throw th;
        }
    }

    /**
     * Generates the plan as one pipeline: the chain of single-input nodes from the plan down to the node that starts
     * it, over that node's source.
     */
    Subplan subplan(LogicalPlan plan) throws SqlException {
        return subplan(plan, null);
    }

    Subplan subplan(LogicalPlan plan, @Nullable SetScan set) throws SqlException {
        return subplan(plan, set, false);
    }

    /**
     * {@code isBuildInput}: the plan is the input of a hash build, which takes the drivers of its table scan as
     * {@link Subplan#localBuild()} when every stage of the plan runs in them.
     */
    Subplan subplan(LogicalPlan plan, @Nullable SetScan set, boolean isBuildInput) throws SqlException {
        final int base = state.chain.size();
        LogicalPlan leaf = plan;
        while (leaf instanceof UnaryPlan stage && !sharedResults.isShared(stage) && !isEmptiedFilter(stage)) {
            state.chain.add(stage);
            leaf = stage.getChild();
        }
        final int enclosingBase = state.chainBase;
        state.chainBase = base;
        try {
            final int producer = sharedResults.sharedProducer(leaf);
            if (producer >= 0) {
                return sharedResults.producerSubplan(producer, base);
            }
            final int read = sharedResults.sharedRead(leaf);
            if (read >= 0) {
                return sharedResults.sharedReadSubplan(read, base);
            }
            if (leaf instanceof ScanPlan scan && scan.isUpdate()) {
                updateTable = scan.getTableToken();
            }
            return switch (leaf) {
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB && scan.isUpdate() -> segments.updateStubSubplan(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB -> segments.emptyScanSubplan(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.POSTING_DISTINCT -> segments.distinctKeysSubplan(scan, base);
                case ScanPlan scan when isEmpty(scan) -> segments.emptyScanSubplan(scan, base);
                case ScanPlan scan -> segments.scanSubplan(scan, base, set, isBuildInput);
                case FunctionSourcePlan source -> segments.functionSourceSubplan(source, base);
                case FilterPlan filter -> {
                    final Subplan input = emptied(subplan(filter.getChild()), filter.getOutput());
                    yield pipeline(input.pipeline(), input.metadata(), input.node(), base, state.chain.size() - 1, null, null, new ObjList<>(),
                            new ObjList<>());
                }
                case SetOperationPlan operation -> sets.setOperationSubplan(operation, base, operation == deferredResultStage,
                        set == null ? null : set.aggregate());
                case JoinPlan join -> joins.joinSubplan(join, base);
                case WindowJoinPlan join -> timeSeriesJoins.windowJoinSubplan(join, base);
                case HorizonJoinPlan horizon -> timeSeriesJoins.horizonSubplan(horizon, base);
                case GuardedReadPlan guarded -> guardedReadSubplan(guarded, base);
                case ReadPlan sharedRead -> throw new AssertionError(sharedRead.getClass().getSimpleName() + " has no shared producer");
                case UnaryPlan stage -> throw new AssertionError("unary stage escaped its chain: " + stage.getClass().getSimpleName());
            };
        } finally {
            state.chain.setPos(base);
            state.chainBase = enclosingBase;
        }
    }

    private Subplan guardedReadSubplan(GuardedReadPlan read, int base) throws SqlException {
        Subplan filtered = null;
        Subplan open = null;
        GuardedReadDescriptor source = null;
        try {
            filtered = subplan(read.getFiltered());
            open = subplan(read.getOpen());
            final RecordMetadata metadata = open.metadata().getTimestampIndex() == -1
                    || filtered.metadata().getTimestampIndex() == open.metadata().getTimestampIndex()
                    ? open.metadata() : GenericRecordMetadata.copyOfSansTimestamp(open.metadata());
            source = new GuardedReadDescriptor(filtered.pipeline(), open.pipeline(), read.getGuard(), emptySchema);
            final ExplainNode filteredNode = filtered.node();
            final ExplainNode openNode = open.node();
            filtered = null;
            open = null;
            source.describe(state.scope());
            final ExplainNode node = subqueries.withSubqueries(
                    new ExplainNode("Conditional Filter")
                            .predicate("guard", printer.expressionText(read.getGuard()))
                            .output(read.getOutput()),
                    read
            ).child(filteredNode).child(openNode);
            final GuardedReadDescriptor described = source;
            source = null;
            return pipeline(described, metadata, node, base, state.chain.size() - 1, null, null, new ObjList<>(), new ObjList<>());
        } catch (Throwable th) {
            Misc.free(source, th);
            if (open != null) {
                Misc.free(open.pipeline(), th);
            }
            if (filtered != null) {
                Misc.free(filtered.pipeline(), th);
            }
            throw th;
        }
    }

    /**
     * The rows of {@code input}, which the plan proves empty: none, as legacy's empty factory gives them in place of the
     * factory it proves empty. The empty source owns the generated input and never opens it, and each opening checks the
     * reads of tables the input holds, see {@link EmptiedDescriptor}. Takes the input.
     */
    Subplan emptied(Subplan input, OutputSchema output) {
        return new Subplan(PipelineDescriptor.of(new EmptiedDescriptor(input.pipeline()), new ObjList<>()), input.metadata(),
                new ExplainNode("Empty Scan").output(output));
    }

    Function recordFunction(BoundExpression expression, OutputSchema input, RecordMetadata metadata) throws SqlException {
        return BatchExpression.recordFunction(expression, input, metadata, functionInstantiator, state.context(), null);
    }

    /**
     * The cursor argument of a call over a table function, whose factory the batch engine reads through a batch
     * source, see {@link CursorBatchSource#of}; any other cursor argument is returned as it is.
     */
    public static Function cursorArgument(Function function, BoundExpression expression, SqlExecutionContext context) throws SqlException {
        if (!(expression instanceof FunctionExpression call) || !(function instanceof CursorFunction cursor)
                || cursor.getRecordCursorFactory() instanceof BatchRecordCursorFactory) {
            return function;
        }
        final RecordCursorFactory factory = cursor.swapRecordCursorFactory(null);
        Closeable owned = factory;
        try {
            final RecordMetadata metadata = CursorBatchSource.metadataOf(factory, context);
            final int direction = factory.getScanDirection();
            final boolean external = factory.usesExternalDataSource();
            final BatchSource source;
            final TableScan scan;
            if (factory instanceof BatchScanProvider provider) {
                scan = provider.newScan(metadata, null);
                owned = scan;
                final ObjList<ObjList<BatchOperator>> stages = new ObjList<>(1);
                stages.add(new ObjList<>());
                source = new DriverSegment(context.getCairoEngine().getConfiguration(), scan, metadata, stages, ChainTraits.ofOperators(stages.getQuick(0), 0),
                        null, BatchRuntime.BATCH_ROW_COUNT, BatchDelivery.RESULT, false, new SegmentSpec());
            } else {
                final IntList indexes = new IntList(metadata.getColumnCount());
                for (int i = 0; i < metadata.getColumnCount(); i++) {
                    indexes.add(i);
                }
                scan = null;
                source = CursorBatchSource.of(factory, indexes);
            }
            owned = source;
            final BatchPipeline pipeline = BatchPipeline.of(source, new ObjList<>());
            owned = pipeline;
            final BatchRecordCursorFactory batch = new BatchRecordCursorFactory(metadata, pipeline, new ExplainNode(call.getName()).output(metadata),
                    direction, scan, external);
            cursor.swapRecordCursorFactory(batch);
            return cursor;
        } catch (Throwable th) {
            Misc.free(owned, th);
            throw th;
        }
    }

    /**
     * The descriptor of a filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the
     * predicate over, see {@link FilterDescriptor}; the scope keeps the filter of the first execution it builds for
     * the first driver. Where the plan proves, by {@code algorithm}, that the predicate has one value for the
     * execution, the predicate reads no row, and the filter evaluates it once when it opens. {@code sharedKeys} and
     * {@code sharedScalars}: see {@link FilterDescriptor}.
     */
    FilterDescriptor describeFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                                    RecordMetadata rowMetadata, @Nullable Handle<ObjList<BatchFilter>> sharedKeys,
                                    @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars, @Nullable IntHashSet lateColumns)
            throws SqlException {
        // the filter of a non-WAL UPDATE runs no compiled filter
        final boolean isJitAllowed = updateTable == null || state.context().isWalApplication();
        final FilterDescriptor descriptor = new FilterDescriptor(predicate, isGate(algorithm), isJitAllowed, input, metadata, rowMetadata, sharedKeys,
                sharedScalars, lateColumns);
        try {
            descriptor.describe(state.scope());
            return descriptor;
        } catch (Throwable th) {
            Misc.free(descriptor, th);
            throw th;
        }
    }

    private static final class GuardedReadDescriptor extends SourceDescriptor<BatchSource> {
        private final OutputSchema emptySchema;
        private final PipelineDescriptor filtered;
        private final BoundExpression guard;
        private final boolean isGuardWaiting;
        private final PipelineDescriptor open;

        private GuardedReadDescriptor(PipelineDescriptor filtered, PipelineDescriptor open, BoundExpression guard, OutputSchema emptySchema) {
            this.filtered = filtered;
            this.open = open;
            this.guard = guard;
            this.isGuardWaiting = BatchOpen.canSuspend(guard, null);
            this.emptySchema = emptySchema;
        }

        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(null, filtered);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, open));
        }

        @Override
        BatchSource build(ExecutionScope scope, int driver) throws SqlException {
            BatchPipeline filteredPipeline = null;
            BatchPipeline openPipeline = null;
            Function guardFunction = null;
            try {
                filteredPipeline = filtered.instantiate(scope);
                openPipeline = open.instantiate(scope);
                guardFunction = scope.getFunctionInstantiator().instantiate(guard, emptySchema, scope.getExecutionContext());
                return new GuardedReadSource(filteredPipeline, openPipeline, guardFunction, isGuardWaiting);
            } catch (Throwable th) {
                Misc.free(guardFunction, th);
                Misc.free(openPipeline, th);
                Misc.free(filteredPipeline, th);
                throw th;
            }
        }

        @Override
        boolean hasDeferredProjection() {
            return filtered.hasDeferredProjection() || open.hasDeferredProjection();
        }
    }

    private static final class GuardedReadSource implements BatchSource {
        private final BatchPipeline filtered;
        private final Function guard;
        private final boolean isGuardWaiting;
        private final BatchPipeline openPipeline;
        private @Nullable BatchPipeline active;
        private boolean isGuardOpen;

        private GuardedReadSource(BatchPipeline filtered, BatchPipeline openPipeline, Function guard, boolean isGuardWaiting) {
            this.filtered = filtered;
            this.openPipeline = openPipeline;
            this.guard = guard;
            this.isGuardWaiting = isGuardWaiting;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            if (isGuardWaiting) {
                open.await(this::evaluateGuard);
                open.then(this::openActive);
            } else {
                open.then(this::evaluateAndOpen);
            }
        }

        private void evaluateAndOpen(BatchOpen open) throws SqlException {
            evaluateGuard(open);
            active.beginOpen(open);
        }

        private void evaluateGuard(BatchOpen open) throws SqlException {
            isGuardOpen = true;
            final boolean isApplied;
            try {
                isApplied = GuardedFilterFunctionFactory.isFilterApplied(guard, open.getExecutionContext());
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                isGuardOpen = false;
                throw th;
            }
            isGuardOpen = false;
            active = isApplied ? filtered : openPipeline;
        }

        private void openActive(BatchOpen open) throws SqlException {
            active.beginOpen(open);
        }

        @Override
        public long calculateSize() {
            return active != null ? active.calculateSize() : -1;
        }

        @Override
        public long calculateSizeForCount() {
            return active != null ? active.calculateSizeForCount() : -1;
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, guard);
            failure = Misc.freeBestEffort(failure, filtered);
            failure = Misc.freeBestEffort(failure, openPipeline);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void demand(long rows) {
            if (active != null) {
                active.demand(rows);
            }
        }

        @Override
        public void finishRead() {
            if (active != null) {
                active.finishRead();
            }
        }

        @Override
        public int getScanDirection() {
            if (active != null) {
                return active.getScanDirection();
            }
            final int direction = openPipeline.getScanDirection();
            return filtered.getScanDirection() == direction ? direction : RecordCursorFactory.SCAN_DIRECTION_OTHER;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return active.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasDeferredProjection() {
            return filtered.hasDeferredProjection() || openPipeline.hasDeferredProjection();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return active.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            return active.next();
        }

        @Override
        public @Nullable BatchView nextBuffered() {
            return active.nextBuffered();
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
            if (active != null) {
                active.readEvidence(sink);
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (isGuardOpen) {
                isGuardOpen = false;
                failure = Function.cursorClosed(failure, guard);
            }
            final BatchPipeline current = active;
            active = null;
            return current != null ? BatchSource.releaseSafely(current, failure) : failure;
        }

        @Override
        public long reportedSize() {
            return active != null ? active.reportedSize() : -1;
        }

        @Override
        public boolean retainsNativePages() {
            return active != null ? active.retainsNativePages() : filtered.retainsNativePages() && openPipeline.retainsNativePages();
        }

        @Override
        public @Nullable ScanAccess scanAccess() {
            return active != null ? active.scanAccess() : null;
        }

        @Override
        public void startScanAhead() {
            if (active != null) {
                active.startScanAhead();
            }
        }

        @Override
        public void stop() {
            if (active != null) {
                active.stop();
            }
        }
    }
}
