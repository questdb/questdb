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
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.InstantiatedIntervalBounds;
import io.questdb.griffin.IntervalAnalysis;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.batch.BatchAggregatePlanner.Fusion;
import io.questdb.griffin.batch.BatchAggregatePlanner.FusionInput;
import io.questdb.griffin.batch.BatchSetPlanner.SetScan;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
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
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import java.io.Closeable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.BatchRuntime.executionDriverCount;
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
    final JoinStepLayout joinSteps = new JoinStepLayout(this);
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
    // the result feeds a table writer, which reads only the text of its SYMBOL columns
    boolean isTableWriterResult;
    // how the scans of the plan the generator describes read their tables
    ReadPathPolicy readPaths;
    // the cache of the plan being generated; live view input stages and their sub-queries compile with none
    @Nullable BatchArtifactCache artifacts;
    // extracts the runtime intervals of the scans of an execution that the generator instantiates, see
    // ExecutionScope#extractIntervals
    private final ExecutionScope.IntervalSource executionIntervals;
    private ObjList<AbstractPartitionFrameCursorFactory> tableScans;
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
        this.executionIntervals = this::extractExecutionIntervals;
        this.intervalAnalysis = new IntervalAnalysis(configuration);
    }

    public void compileLiveViewStages(WindowPlan window, @Nullable ProjectPlan output, BatchLiveViewWindowFactory stage,
                                      SqlExecutionContext context) throws SqlException {
        // the stages belong to no plan: they build the operators of the live view at once
        state.begin(new ExecutionScope(executionDriverCount(context), null, asm, compiledPredicates, functionInstantiator, executionIntervals, context,
                new ObjList<>(), new ObjList<>()));
        try {
            liveViews.compile(window, output, stage);
        } finally {
            state.end();
        }
    }

    /**
     * Extracts the runtime intervals of {@code scan}, over partitions of {@code partitionBy}, in {@code context}, which
     * the caller owns: the intervals its predicate bounds, the range a context imposes on its table, such as a
     * materialized view refresh's, and the intervals of its window join. The bound source builds the functions of the
     * bounds, and records how while a template records, see {@link InstantiatedIntervalBounds#beginTemplate}.
     */
    RuntimeIntrinsicIntervalModel extractIntervals(ScanPlan scan, int partitionBy, SqlExecutionContext context) throws SqlException {
        final BoundExpression predicate = scan.getIntervalPredicate();
        intervals.of(scan.getNativeTimestampType());
        try {
            if (predicate != null) {
                intervals.extract(predicate, scan.getNativeTimestampColumnId(), scan.getOutput(), intervalBounds, expressionRewriter, scan.getDepth(), context);
            }
            if (context.isOverriddenIntrinsics(scan.getTableToken())) {
                intervals.override(scan.getTableToken(), context);
            }
            final WindowJoinStep join = scan.getJoinIntervalStep();
            if (join != null) {
                final int type = scan.getNativeTimestampType();
                intervals.merge(scan.getJoinIntervals(), join.getIntervalLo(type), join.getIntervalHi(type));
            }
            return intervals.build(partitionBy);
        } finally {
            intervals.clear();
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
            return generate(root, executionContext, null, artifacts);
        } finally {
            this.isTableWriterResult = false;
            this.readPaths = null;
        }
    }

    /**
     * Builds another execution of a prepared plan: instantiates the descriptors of {@code plan}, with the code of
     * {@code artifacts}, the plan's cache.
     */
    public BatchExecution instantiateExecution(SqlExecutionContext executionContext, BatchArtifactCache artifacts, BatchPlan plan) throws SqlException {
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
     * artifact cache, or of the live view input stages {@code parent} compiles: each consumer instantiates the plan the
     * parent's generation prepared for it, see {@link #prepareSubquery}, and a sub-query of the stages, which belong to
     * no plan, generates whole.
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
        final SubqueryPlan plan = parent.subqueries.describedSubquery(subquery, isPageFrameRead);
        return plan != null ? instantiateSubquery(plan, executionContext, parent)
                : generateChild(subquery, executionContext, parent, isPageFrameRead);
    }

    /**
     * The plan of the sub-query {@code subquery} of the plan {@code parent} generates, from which each execution of the
     * parent, the first included, builds the sub-query of each consumer, see {@link SubqueryPlan#instantiate}: the
     * generation builds no execution of it. With {@code pageFrames}, its consumer reads the page frames of its scan. The
     * plan shares the containing statement's EXPLAIN numbers.
     */
    public SubqueryPlan prepareSubquery(Subquery subquery, SqlExecutionContext context, BatchPlanGenerator parent, boolean pageFrames)
            throws SqlException {
        final BatchTestHooks.CompileObserver observer = context.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onGenerate();
        }
        readPaths = new ReadPathPolicy(configuration, pageFrames, context.isPartitionFormatChangeTolerated());
        final boolean ownsSnapshots = begin(context, parent.artifacts, parent);
        SubqueryPlan prepared = null;
        Throwable failure = null;
        try {
            final GeneratedPlan generated = generatePlan(subquery.getRoot(), context, parent.printer);
            try {
                prepared = new SubqueryPlan(subquery.getRoot(), generated.plan(), generated.metadata(), generated.notes(), generated.scanDirection(),
                        state.hasExternalDataSource, state.hasCompiledFilter, pageFrames);
            } catch (Throwable th) {
                Misc.free(generated.plan(), th);
                throw th;
            }
            return prepared;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            readPaths = null;
            end(ownsSnapshots, failure, prepared);
        }
    }

    /**
     * The sub-query {@code subquery} of live view input stages, which {@code parent} compiles without a plan that could
     * hold the sub-query's.
     */
    private BatchRecordCursorFactory generateChild(Subquery subquery, SqlExecutionContext context, BatchPlanGenerator parent, boolean pageFrames)
            throws SqlException {
        assert !parent.subqueries.hasPlans() : "an execution builds a sub-query that no node of its plan claims";
        readPaths = new ReadPathPolicy(configuration, pageFrames, context.isPartitionFormatChangeTolerated());
        try {
            return generate(subquery.getRoot(), context, parent, parent.artifacts);
        } finally {
            readPaths = null;
        }
    }

    private BatchRecordCursorFactory generate(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            @Nullable BatchPlanGenerator parent,
            @Nullable BatchArtifactCache artifacts
    ) throws SqlException {
        final BatchTestHooks.CompileObserver observer = executionContext.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onGenerate();
        }
        final boolean ownsSnapshots = begin(executionContext, artifacts, parent);
        BatchRecordCursorFactory factory = null;
        Throwable failure = null;
        try {
            factory = generateFactory(root, executionContext);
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
        state.begin(new ExecutionScope(executionDriverCount(executionContext), artifacts, asm, compiledPredicates, functionInstantiator, executionIntervals,
                executionContext, tableScans, emptyReads));
        return ownsSnapshots;
    }

    /**
     * The runtime intervals of {@code scan} for an execution the generator instantiates, see
     * {@link ExecutionScope#extractIntervals}: the planning of the scan knows whether they wait for WAL progress.
     */
    private RuntimeIntrinsicIntervalModel extractExecutionIntervals(ScanPlan scan, int partitionBy, SqlExecutionContext context) throws SqlException {
        try {
            return extractIntervals(scan, partitionBy, context);
        } finally {
            intervalBounds.takeSuspendable();
        }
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
     * The factory of the plan of {@code root}, with the plan's first execution, see {@link #generatePlan}.
     */
    private BatchRecordCursorFactory generateFactory(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException {
        final GeneratedPlan generated = generatePlan(root, executionContext, null);
        return newFactory(generated.metadata(), generated.plan(), generated.notes(), generated.scanDirection(), generated.table());
    }

    /**
     * Generates the plan of {@code root}, which the caller owns, and builds no execution of it. A nested child shares its
     * enclosing SQL printer's sub-query numbers.
     */
    private GeneratedPlan generatePlan(LogicalPlan root, SqlExecutionContext executionContext, @Nullable LogicalPlanPrinter enclosing)
            throws SqlException {
        final ScanPlan updated = root instanceof ProjectPlan ? LogicalPlans.updateScan(root) : null;
        final ProjectPlan set = updated != null ? (ProjectPlan) root : null;
        state.plan(Parallelism.of(executionContext), set, updated);
        printer.of(root, enclosing);
        BatchFallibility.deriveValueFacts(root);
        deliveries.plan(root);
        TableToken rowIdTable = null;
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
                    state.requiredRowIdScan = scan;
                    rowIdTable = scan.getTableToken();
                }
            }
            sharedResults.collectSharedReads(root);
            if (set != null) {
                subplan = update(set);
            } else {
                if (root instanceof ProjectPlan || root instanceof FilterPlan || root instanceof LimitPlan) {
                    state.deferredResultStage = root;
                }
                subplan = requiresLiveGetters(root) ? deferredInput(root, true) : subplan(root);
            }
        } catch (Throwable th) {
            Misc.freeObjList(describedSubqueries, th);
            throw th;
        } finally {
            state.deferredResultStage = null;
            state.requiredRowIdScan = null;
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
            plan = new BatchPlan(subplan.pipeline(), isFrameCapable, state.assignments, state.adaptiveIndexes, describedSubqueries);
        } catch (Throwable th) {
            Misc.freeObjList(describedSubqueries, th);
            Misc.free(subplan.pipeline(), th);
            throw th;
        }
        return new GeneratedPlan(plan, metadata, notes, scanDirection, set != null ? state.getUpdateTable() : rowIdTable);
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
            return new BatchRecordCursorFactory(metadata, plan, first, notes, scanDirection, updateTable, state.hasExternalDataSource, state.hasCompiledFilter);
        } catch (Throwable th) {
            Misc.free(first, th);
            Misc.free(plan, th);
            throw th;
        }
    }

    /**
     * The rows of an UPDATE, whose assignments {@link GenerationState#assignments} describes.
     */
    private Subplan update(ProjectPlan set) throws SqlException {
        final Subplan input = subplan(set.getChild());
        try {
            final UpdateAssignments described = new UpdateAssignments(set, input.metadata());
            state.assignments = described;
            described.show(subqueries.withSubqueries(new ExplainNode("Update").table(state.getUpdateTable().getTableName())
                    .detail("set", printer.projectionText(set)).output(set.getOutput()), set));
            return new Subplan(input.pipeline(), described.getMetadata());
        } catch (Throwable th) {
            Misc.free(input.pipeline(), th);
            throw th;
        }
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} into operators over the source, after {@code operators},
     * as one pipeline that owns the source and the operators, on success or failure.
     */
    Subplan pipeline(SourceDescriptor<?> source, RecordMetadata metadata, int base, int top, @Nullable ScanPlan scan,
                     @Nullable SegmentDescriptor segment, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        return pipeline(source, metadata, base, top, scan, segment, operators, false);
    }

    /**
     * {@code segment}: the source, when it is a driver segment that the stages may read, or null.
     */
    Subplan pipeline(SourceDescriptor<?> source, RecordMetadata metadata, int base, int top, @Nullable ScanPlan scan,
                     @Nullable SegmentDescriptor segment, ObjList<OperatorDescriptor<?>> operators, boolean distributeGroups) throws SqlException {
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
                    metadata = lowering.lowerOrderSensitive(i, groupTop, scan, segment, metadata, operators, hasUnionProjection || deferResult);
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
                    source.show(explainer.explain(distinct).workers(drivers).note("workers share hash partitions"));
                    metadata = distinctFusion.finish(aggregates, metadata, operators, partials, drivers, false);
                    scan = null;
                    segment = null;
                    distributeGroups = false;
                    i--;
                } else if (distributeGroups && state.parallelism().isParallel()
                        && (partitioned = Fusion.choose(stage, FusionInput.ORDERED_ROWS)) != null) {
                    metadata = partitioned.finish(aggregates, metadata, operators, null, 0, false);
                    distributeGroups = false;
                } else {
                    metadata = lowering.lower(stage, scan, segment, metadata, operators, true);
                }
            }
            return new Subplan(PipelineDescriptor.of(source, operators), metadata);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            throw th;
        }
    }

    boolean feedsResult(LogicalPlan stage) {
        LogicalPlan plan = state.deferredResultStage;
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
        final LogicalPlan previous = state.deferredResultStage;
        Subplan input;
        try {
            if (deferStage) {
                state.deferredResultStage = leaf;
            }
            input = subplan(leaf);
        } finally {
            state.deferredResultStage = previous;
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
                    operators.getQuick(0).show(explainer.explain(limit));
                    input = new Subplan(PipelineDescriptor.of(input.pipeline(), operators), input.metadata());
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
            projection.show(explainer.explain(project));
            return new Subplan(PipelineDescriptor.of(base.pipeline(), operators), projection.getMetadata());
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
     * {@code isBuildInput}: the plan is the input of a hash build, which takes the drivers of its scan, of a table or of
     * a table function whose rows come in page frames, as {@link Subplan#localBuild()} when every stage of the plan runs
     * in them.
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
            return switch (leaf) {
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB && scan.isUpdate() -> segments.updateStubSubplan(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB -> segments.emptyScanSubplan(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.POSTING_DISTINCT -> segments.distinctKeysSubplan(scan, base);
                case ScanPlan scan when isEmpty(scan) -> segments.emptyScanSubplan(scan, base);
                case ScanPlan scan -> segments.scanSubplan(scan, base, set, isBuildInput);
                case FunctionSourcePlan source -> segments.functionSourceSubplan(source, base, isBuildInput);
                case FilterPlan filter -> {
                    final Subplan input = emptied(subplan(filter.getChild()), filter.getOutput());
                    yield pipeline(input.pipeline(), input.metadata(), base, state.chain.size() - 1, null, null, new ObjList<>());
                }
                case SetOperationPlan operation -> sets.setOperationSubplan(operation, base, operation == state.deferredResultStage,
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
            filtered = null;
            open = null;
            source.show(subqueries.withSubqueries(
                    new ExplainNode("Conditional Filter")
                            .predicate("guard", printer.expressionText(read.getGuard()))
                            .output(read.getOutput()),
                    read
            ));
            final GuardedReadDescriptor described = source;
            source = null;
            return pipeline(described, metadata, base, state.chain.size() - 1, null, null, new ObjList<>());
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
        final EmptiedDescriptor emptied = new EmptiedDescriptor(input.pipeline());
        emptied.show(new ExplainNode("Empty Scan").output(output));
        return new Subplan(PipelineDescriptor.of(emptied, new ObjList<>()), input.metadata());
    }

    /**
     * The descriptor of a filter of rows of {@code metadata}, which the predicate reads all columns of, see
     * {@link #describeFilter(BoundExpression, FilterPlan.Algorithm, OutputSchema, RecordMetadata, RecordMetadata, FilterDescriptor.DriverReads)}.
     */
    OperatorDescriptor<?> describeFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata)
            throws SqlException {
        return describeFilter(predicate, algorithm, input, metadata, metadata, FilterDescriptor.DriverReads.NONE);
    }

    /**
     * The descriptor of a filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the
     * predicate over, see {@link FilterDescriptor}, or of a {@link GateDescriptor gate} where the plan proves, by
     * {@code algorithm}, that the predicate has one value for the execution.
     */
    OperatorDescriptor<?> describeFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                                         RecordMetadata rowMetadata, FilterDescriptor.DriverReads driverReads) throws SqlException {
        if (isGate(algorithm)) {
            // a gate ends its input, which no driver's copy does
            assert driverReads.sharedScalars() == null;
            return new GateDescriptor(predicate, rowMetadata.getColumnCount());
        }
        // the filter of a non-WAL UPDATE runs no compiled filter
        final boolean isJitAllowed = state.getUpdateTable() == null || state.context().isWalApplication();
        return FilterDescriptor.of(predicate, isJitAllowed, input, metadata, rowMetadata, driverReads, state.scope());
    }

    /**
     * A plan the generator generated, with the facts of its result: the table an UPDATE writes, or the table whose row
     * ids the result keeps, or null.
     */
    private record GeneratedPlan(BatchPlan plan, RecordMetadata metadata, ObjList<String> notes, int scanDirection, @Nullable TableToken table) {
    }
}
