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


import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.FixedBits;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalBatchGate;
import io.questdb.griffin.batch.PhysicalGate;
import io.questdb.griffin.batch.PhysicalGuardedSource;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.FillSpec;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.LatestOnSpec;
import io.questdb.griffin.batch.agg.PhysicalHashGroupBy;
import io.questdb.griffin.batch.agg.PhysicalHashGroups;
import io.questdb.griffin.batch.agg.PhysicalRounds;
import io.questdb.griffin.batch.agg.PhysicalAdaptiveFillInput;
import io.questdb.griffin.batch.agg.PhysicalRoundsInput;
import io.questdb.griffin.batch.agg.RoundsSpec;
import io.questdb.griffin.batch.expr.ExpressionShares;
import io.questdb.griffin.batch.expr.PhysicalDynamicFilter;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.expr.PhysicalLazyProjection;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.scan.PhysicalEmptied;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.agg.PhysicalDistinct;
import io.questdb.griffin.batch.window.BatchWindowCompiler;
import io.questdb.griffin.batch.window.WindowSteps;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.InstantiatedIntervalBounds;
import io.questdb.griffin.IntervalAnalysis;
import io.questdb.griffin.IntervalExtractor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.WindowLowering;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.NullPlacement;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

import java.io.Closeable;

import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.BatchOperatorLowering.isSortLimit;
import static io.questdb.griffin.batch.BatchRuntime.executionDriverCount;
import static io.questdb.griffin.batch.plan.PlanRules.hasUnstableStage;
import static io.questdb.griffin.batch.plan.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.plan.PlanRules.isEmptiedFilter;
import static io.questdb.griffin.batch.plan.PlanRules.isEmpty;
import static io.questdb.griffin.batch.plan.PlanRules.isGate;
import static io.questdb.griffin.batch.plan.PlanRules.requiresLiveGetters;

public final class BatchPlanGenerator {
    private static final long MAX_FUSED_TOPN_LIMIT = 65_536;
    final BytecodeAssembler asm = new BytecodeAssembler();
    final CairoConfiguration configuration;
    final ObjList<BoundExpression> conjuncts = new ObjList<>();
    final BoundExpressionRewriter expressionRewriter;
    final FunctionInstantiator functionInstantiator;
    final TableFunctionSources functionSources;
    // the analysis of the runtime intervals of a scan that EXPLAIN shows, see BatchPlanExplainer#runtimeIntervalsText
    final IntervalAnalysis intervalAnalysis;
    final InstantiatedIntervalBounds intervalBounds;
    final IntervalExtractor intervals;
    final PlanTables planTables;
    public final LogicalPlanPrinter printer = new LogicalPlanPrinter();
    final StringSink sink = new StringSink();
    final StringSink timestampSink = new StringSink();
    // the state of the generation, which the planners below take as they construct
    final GenerationState state = new GenerationState();
    // the planners keep no state of their own: they read and write the generation state of this generator
    final BatchAggregatePlanner aggregates = new BatchAggregatePlanner(this);
    final BatchPlanExplainer explainer = new BatchPlanExplainer(this);
    final JoinStepLayout joinSteps = new JoinStepLayout(this);
    final TimeStepPlanner timeSteps = new TimeStepPlanner(this);
    final BatchJoinPlanner joins = new BatchJoinPlanner(this);
    final LiveViewStages liveViews = new LiveViewStages(this);
    final BatchOperatorLowering lowering = new BatchOperatorLowering(this);
    final BatchSegmentPlanner segments = new BatchSegmentPlanner(this);
    final BatchSetPlanner sets = new BatchSetPlanner(this);
    final TimeSeriesJoinPlanner timeSeriesJoins = new TimeSeriesJoinPlanner(this);
    // the delivery of each plan's output where parallel drivers produce it, from what its consumer reads
    final DeliveryPlanning deliveries = new DeliveryPlanning();
    // the rows that several consumers read, which the generation computes once
    final SharedResults sharedResults = new SharedResults(this);
    // the sub-queries of the plan the generator describes or builds an execution of
    final SubqueryCatalog subqueries = new SubqueryCatalog(this);

    public void claimSubquery(io.questdb.griffin.plan.logical.Subquery subquery, boolean pageFrames) {
        subqueries.claim(subquery, pageFrames);
    }

    // the result feeds a table writer, which reads only the text of its SYMBOL columns
    boolean isTableWriterResult;
    // how the scans of the plan the generator describes read their tables
    ReadPathPolicy readPaths;
    // the classes of the plan being generated; live view input stages and their sub-queries keep none
    @Nullable BytecodeAssembler.DefinedClasses classes;
    // extracts the runtime intervals of the scans of an execution that the generator instantiates, see
    // ExecutionScope#extractIntervals
    private final ExecutionScope.IntervalSource executionIntervals;
    private final PlanReadIds windowReadIds = new PlanReadIds();
    private final IntList windowReadIdList = new IntList();
    private final IntHashSet windowUsedOutputs = new IntHashSet();
    private final ExpressionVisitor cursorCheck = expression -> expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    final @Nullable PlanHints planHints;
    private final @Nullable RuntimeFilterCatalog runtimeFilterCatalog;
    private ObjList<AbstractPartitionFrameCursorFactory> tableScans;
    // the most workers that help an execution of the plan being generated or instantiated; the sub-queries that the
    // generator compiles for no plan have no limit
    private int workerLimit = Integer.MAX_VALUE;
    // the frames of the reads of tables the plan proves empty, which a sub-query shares with its parent, as tableScans
    private ObjList<PartitionFrameCursorFactory> emptyReads;

    @org.jetbrains.annotations.TestOnly
    public BatchPlanGenerator(
            CairoConfiguration configuration,
            FunctionInstantiator functionInstantiator,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            PlanTables planTables
    ) {
        this(configuration, functionInstantiator, functionSources, expressionRewriter, planTables, null);
    }

    public BatchPlanGenerator(
            CairoConfiguration configuration,
            FunctionInstantiator functionInstantiator,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            PlanTables planTables,
            @Nullable RuntimeFilterCatalog runtimeFilterCatalog
    ) {
        this(configuration, functionInstantiator, functionSources, expressionRewriter, planTables, runtimeFilterCatalog, null);
    }

    public BatchPlanGenerator(
            CairoConfiguration configuration,
            FunctionInstantiator functionInstantiator,
            TableFunctionSources functionSources,
            BoundExpressionRewriter expressionRewriter,
            PlanTables planTables,
            @Nullable RuntimeFilterCatalog runtimeFilterCatalog,
            @Nullable PlanHints planHints
    ) {
        this.configuration = configuration;
        this.functionInstantiator = functionInstantiator;
        this.functionSources = functionSources;
        this.expressionRewriter = expressionRewriter;
        this.planTables = planTables;
        this.runtimeFilterCatalog = runtimeFilterCatalog;
        this.planHints = planHints;
        this.intervalBounds = new InstantiatedIntervalBounds(functionInstantiator, true);
        this.intervals = new IntervalExtractor(configuration);
        this.executionIntervals = this::extractExecutionIntervals;
        this.intervalAnalysis = new IntervalAnalysis(configuration);
    }

    public void compileLiveViewStages(WindowPlan window, @Nullable ProjectPlan output, BatchLiveViewWindowFactory stage,
                                      SqlExecutionContext context) throws SqlException {
        // the stages belong to no plan: they build the operators of the live view at once
        state.begin(new ExecutionScope(executionDriverCount(context), asm, functionInstantiator, executionIntervals, context, new ObjList<>(), new ObjList<>()));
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
        RuntimeIntrinsicIntervalModel model = null;
        Throwable failure = null;
        try {
            if (predicate != null) {
                intervals.extract(predicate, scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(), scan.getOutput(),
                        scan.hasParquetPartitions(), intervalBounds, expressionRewriter, scan.getDepth(), context);
            }
            if (context.isOverriddenIntrinsics(scan.getTableToken())) {
                intervals.override(scan.getTableToken(), context);
            }
            final WindowJoinStep join = scan.getJoinIntervalStep();
            if (join != null) {
                final int type = scan.getNativeTimestampType();
                intervals.merge(scan.getJoinIntervals(), join.getIntervalLo(type), join.getIntervalHi(type));
            }
            model = intervals.build(partitionBy);
            return model;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable cleanup = Misc.clearBestEffort(failure, intervals);
            if (failure == null && cleanup != null) {
                Misc.free(model, cleanup);
                CairoException.rethrowCleanupFailure(cleanup);
            }
        }
    }

    /**
     * {@code isTableWriterResult}: the result feeds a table writer, which reads only the text of its SYMBOL columns, as
     * INSERT ... SELECT and CREATE TABLE AS SELECT do. {@code isPageFrameRead}: the consumer of the plan reads the page
     * frames of its scan, see {@link SqlExecutionContext#isPageFrameRead()}, which the scan then reads through mapped
     * pages rather than explicit reads, see {@link ReadPathPolicy}. {@code classes}: those of the plan the generation
     * belongs to, through which it defines classes. {@code workerLimit}: the most workers that may help the statement, see
     * {@link SqlHints#PARALLEL_HINT}.
     */
    public RecordCursorFactory generate(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            boolean isTableWriterResult,
            boolean isPageFrameRead,
            int workerLimit,
            BytecodeAssembler.DefinedClasses classes
    ) throws SqlException {
        this.isTableWriterResult = isTableWriterResult;
        this.readPaths = new ReadPathPolicy(configuration, isPageFrameRead, executionContext.isPartitionFormatChangeTolerated(), planHints);
        try {
            return generate(root, executionContext, null, workerLimit, classes);
        } finally {
            this.isTableWriterResult = false;
            this.readPaths = null;
        }
    }

    /**
     * Builds another execution of a prepared plan: instantiates the physical nodes of {@code plan}, with {@code classes},
     * those the plan defined. {@code analysis}: what the execution measures as EXPLAIN ANALYZE runs it, or null.
     */
    public BatchExecution instantiateExecution(SqlExecutionContext executionContext, BytecodeAssembler.DefinedClasses classes, PhysicalPlan plan,
                                               @Nullable PlanAnalysis analysis) throws SqlException {
        begin(executionContext, classes, null, plan.getWorkerLimit(), analysis);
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
     * no plan, generates whole. With {@code isPageFrameRead}, its consumer reads the page frames of its scan, see
     * {@link SqlExecutionContext#isPageFrameRead()}, which the sub-query then reads through mapped pages rather than
     * explicit reads, see {@link ReadPathPolicy}.
     */
    public RecordCursorFactory generate(Subquery subquery, SqlExecutionContext executionContext, BatchPlanGenerator parent, boolean isPageFrameRead)
            throws SqlException {
        final SubqueryPlan plan = parent.subqueries.physicalSubquery(subquery, isPageFrameRead);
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
        readPaths = new ReadPathPolicy(configuration, pageFrames, context.isPartitionFormatChangeTolerated(), planHints);
        final boolean ownsSnapshots = begin(context, parent.classes, parent, parent.workerLimit, null);
        SubqueryPlan prepared = null;
        Throwable failure = null;
        try {
            final GeneratedPlan generated = generatePlan(subquery.getRoot(), context, parent.printer);
            try {
                prepared = new SubqueryPlan(subquery.getRoot(), generated.plan(), generated.metadata(), generated.notes(), generated.scanDirection(),
                        state.hasExternalDataSource, generated.hasTableScanTimestamp(), generated.hasNonNullTimestamp(), pageFrames);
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
        readPaths = new ReadPathPolicy(configuration, pageFrames, context.isPartitionFormatChangeTolerated(), planHints);
        try {
            return generate(subquery.getRoot(), context, parent, parent.workerLimit, parent.classes);
        } finally {
            readPaths = null;
        }
    }

    private BatchRecordCursorFactory generate(
            LogicalPlan root,
            SqlExecutionContext executionContext,
            @Nullable BatchPlanGenerator parent,
            int workerLimit,
            @Nullable BytecodeAssembler.DefinedClasses classes
    ) throws SqlException {
        final BatchTestHooks.CompileObserver observer = executionContext.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onGenerate();
        }
        final boolean ownsSnapshots = begin(executionContext, classes, parent, workerLimit, null);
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
        // A page-frame subquery (touch(...)) reads its table lazily only when evaluated, so isolate its
        // table scans from the parent factory's eager tableReferences / snapshot validation on EXPLAIN.
        final boolean isLazyPageFrames = plan.isPageFrames();
        final boolean ownsSnapshots = begin(executionContext, parent.classes, parent, parent.workerLimit,
                parent.state.scope().getAnalysis(), isLazyPageFrames);
        assert !ownsSnapshots : "the sub-query of an execution reads its tables under the execution's snapshots";
        subqueries.ofPlans(plan.getPlan().getSubqueryPlans());
        BatchRecordCursorFactory subquery = null;
        Throwable failure = null;
        try {
            subquery = plan.instantiate(state.scope());
            if (isLazyPageFrames) {
                subquery.shareTableSnapshots(tableScans);
            }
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
     * the classes that the plan defined; returns whether the execution owns the snapshots of the tables it reads, which a
     * sub-query shares with the plan of {@code parent}. {@code analysis}: what the execution measures, or null.
     */
    private boolean begin(SqlExecutionContext executionContext, @Nullable BytecodeAssembler.DefinedClasses classes, @Nullable BatchPlanGenerator parent,
                          int workerLimit, @Nullable PlanAnalysis analysis) {
        return begin(executionContext, classes, parent, workerLimit, analysis, false);
    }

    private boolean begin(SqlExecutionContext executionContext, @Nullable BytecodeAssembler.DefinedClasses classes, @Nullable BatchPlanGenerator parent,
                          int workerLimit, @Nullable PlanAnalysis analysis, boolean isIsolateTableScans) {
        this.classes = classes;
        this.workerLimit = workerLimit;
        asm.setDefinedClasses(classes);
        final boolean ownsSnapshots = parent == null || parent.tableScans == null;
        tableScans = ownsSnapshots || isIsolateTableScans ? new ObjList<>(0) : parent.state.scope().getTableScans();
        emptyReads = ownsSnapshots || isIsolateTableScans ? new ObjList<>(0) : parent.state.scope().getEmptyReads();
        state.begin(new ExecutionScope(executionDriverCount(executionContext, workerLimit), asm, functionInstantiator, executionIntervals, executionContext,
                tableScans, emptyReads, analysis, new ExpressionShares(true),
                new ExecutionMemory(ownsSnapshots ? null : parent.state.scope().getMemory())));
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

    /**
     * Transfers the result to the caller only after all temporary planning resources have been released.
     */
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
        failure = subqueries.clear(failure);
        tableScans = null;
        emptyReads = null;
        asm.setDefinedClasses(null);
        classes = null;
        workerLimit = Integer.MAX_VALUE;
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
        return newFactory(generated.metadata(), generated.plan(), generated.notes(), generated.scanDirection(), generated.table(),
                generated.hasTableScanTimestamp(), generated.hasNonNullTimestamp());
    }

    /**
     * Generates the plan of {@code root}, which the caller owns, and builds no execution of it. A nested child shares its
     * enclosing SQL printer's sub-query numbers.
     */
    private GeneratedPlan generatePlan(LogicalPlan root, SqlExecutionContext executionContext, @Nullable LogicalPlanPrinter enclosing)
            throws SqlException {
        final ScanPlan updated = root instanceof ProjectPlan ? LogicalPlans.updateScan(root) : null;
        final ProjectPlan set = updated != null ? (ProjectPlan) root : null;
        final Parallelism parallelism = Parallelism.of(executionContext, workerLimit);
        state.plan(parallelism, set, updated);
        state.runtimeFilters = runtimeFilterCatalog != null && !runtimeFilterCatalog.isEmpty()
                ? new RuntimeFilterRegistry(runtimeFilterCatalog, planTables, functionSources, executionContext) : null;
        printer.of(root, enclosing);
        BatchFallibility.deriveValueFacts(root);
        deliveries.plan(root, state.observedDrivingPlans);
        TableToken rowIdTable = null;
        final ObjList<SubqueryPlan> describedSubqueries = new ObjList<>(0);
        subqueries.ofPlans(describedSubqueries);
        final Subplan subplan;
        try {
            if (executionContext.isViewMetadataSubquery()) {
                SqlExecutionRequirements.checkViewMetadataPlan(root);
            }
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
                subplan = requiresLiveGetters(root) ? deferredInput(root) : subplan(root);
            }
            try {
                sharedResults.chooseDeliveries(subplan.pipeline());
            } catch (Throwable th) {
                Misc.free(subplan.pipeline(), th);
                throw th;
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
        final ObjList<String> notes = new ObjList<>(0);
        int scanDirection = RecordCursorFactory.SCAN_DIRECTION_FORWARD;
        PhysicalProperties.ScanDirection direction = PhysicalProperties.ScanDirection.UNKNOWN;
        final PhysicalPlan plan;
        final UpdateAssignments planAssignments = state.assignments;
        state.assignments = null;
        try {
            assert subqueries.isShown() : "sub-query generated where no operation can show it";
            if (set == null) {
                direction = PhysicalProperties.scanDirection(root);
                if (metadata.getTimestampIndex() >= 0) {
                    notes.add("output ordered by " + metadata.getColumnName(metadata.getTimestampIndex())
                            + (direction == PhysicalProperties.ScanDirection.BACKWARD ? " desc" : ""));
                }
                if (direction != PhysicalProperties.ScanDirection.UNKNOWN) {
                    scanDirection = direction.factoryDirection();
                }
            }
            if (enclosing == null && parallelism.getLimitNote() != null) {
                notes.add(parallelism.getLimitNote());
            }
            final boolean isFrameCapable = set == null && PhysicalProperties.supportsPageFrameCursor(root) == PhysicalProperties.Capability.YES;
            if (isFrameCapable && subplan.pipeline().getBareSource() instanceof PhysicalSegment segment) {
                readPaths.servePageFrames(segment.getReadPath());
            }
            readPaths.finalizeOutcomes();
            plan = new PhysicalPlan(subplan.pipeline(), isFrameCapable, planAssignments, state.adaptiveIndexes, describedSubqueries, workerLimit);
        } catch (Throwable th) {
            Misc.free(planAssignments, th);
            Misc.freeObjList(describedSubqueries, th);
            Misc.free(subplan.pipeline(), th);
            throw th;
        }
        final boolean hasOrderedDirection = direction == PhysicalProperties.ScanDirection.FORWARD
                || direction == PhysicalProperties.ScanDirection.BACKWARD;
        final boolean hasTableScanTimestamp = set == null
                && metadata.getTimestampIndex() >= 0
                && hasOrderedDirection
                && hasTableScanTimestamp(root);
        final boolean hasNonNullTimestamp = set == null
                && metadata.getTimestampIndex() >= 0
                && direction != PhysicalProperties.ScanDirection.UNKNOWN
                && hasNonNullTimestamp(root);
        return new GeneratedPlan(plan, metadata, notes, scanDirection, set != null ? state.getUpdateTable() : rowIdTable,
                hasTableScanTimestamp, hasNonNullTimestamp);
    }

    private static boolean hasNonNullTimestamp(LogicalPlan plan) {
        final int tsIdx = PhysicalProperties.timestampIndex(plan);
        if (tsIdx < 0) {
            return false;
        }
        return switch (plan) {
            case ScanPlan _ -> true;
            case FunctionSourcePlan _ -> true;
            case FilterPlan filter -> hasNonNullTimestamp(filter.getChild());
            case LimitPlan limit -> hasNonNullTimestamp(limit.getChild());
            case ProjectPlan project -> {
                if (project.hasTimestampDeclaration()) {
                    yield true;
                }
                final BoundExpression expr = project.getExpressions().getQuick(tsIdx);
                yield expr instanceof ColumnExpression col
                        && !col.isCast()
                        && project.getChild().getOutput().getColumnIndexById(col.getColumnId()) == PhysicalProperties.timestampIndex(project.getChild())
                        && hasNonNullTimestamp(project.getChild());
            }
            case SortPlan sort -> {
                final LogicalPlan child = sort.getChild();
                final int childTsIdx = PhysicalProperties.timestampIndex(child);
                if (childTsIdx < 0 || !hasNonNullTimestamp(child)) {
                    yield false;
                }
                if (sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER) {
                    yield tsIdx == childTsIdx;
                }
                yield sort.getColumnIds().size() > 0
                        && child.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0)) == childTsIdx;
            }
            case SampleByPlan sample -> hasNonNullTimestamp(sample.getChild());
            case FillPlan fill -> hasNonNullTimestamp(fill.getChild());
            case LatestByPlan latest -> hasNonNullTimestamp(latest.getChild());
            case WindowPlan window -> hasNonNullTimestamp(window.getChild());
            case WindowJoinPlan join -> hasNonNullTimestamp(join.getMaster());
            case HorizonJoinPlan join -> hasNonNullTimestamp(join.getMaster());
            case DistinctPlan distinct -> hasNonNullTimestamp(distinct.getChild());
            case AggregatePlan agg -> {
                if (agg.isSampleBy() && tsIdx == agg.getBucketKeyIndex()) {
                    yield hasNonNullTimestamp(agg.getChild());
                }
                final LogicalPlan child = agg.getChild();
                final int childTsIdx = PhysicalProperties.timestampIndex(child);
                if (childTsIdx < 0 || agg.hasGroupingSets() || tsIdx >= agg.getGroupingExpressions().size()
                        || !hasNonNullTimestamp(child)) {
                    yield false;
                }
                final BoundExpression key = agg.getGroupingExpressions().getQuick(tsIdx);
                yield key instanceof ColumnExpression col
                        && !col.isCast()
                        && child.getOutput().getColumnIndexById(col.getColumnId()) == childTsIdx;
            }
            case JoinPlan join -> {
                if (join.hasExplicitTimestamp()) {
                    yield true;
                }
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                if (ordered.size() == 0) {
                    yield false;
                }
                for (int i = 1, n = ordered.size(); i < n; i++) {
                    if (ordered.getQuick(i).getJoinType().isMasterNulling()) {
                        yield false;
                    }
                }
                yield hasNonNullTimestamp(ordered.getQuick(0).getInput());
            }
            case GuardedReadPlan read -> hasNonNullTimestamp(read.getOpen()) && hasNonNullTimestamp(read.getFiltered());
            case SourceReadPlan read -> hasNonNullTimestamp(read.getSource().getInput());
            case ReadPlan read -> hasNonNullTimestamp(read.getTarget());
            case SetOperationPlan set -> !set.getOperation().isUnion()
                    && !set.isCastRequired()
                    && hasNonNullTimestamp(set.getLeft());
            default -> false;
        };
    }

    private static boolean hasTableScanTimestamp(LogicalPlan plan) {
        final int tsIdx = PhysicalProperties.timestampIndex(plan);
        if (tsIdx < 0) {
            return false;
        }
        return switch (plan) {
            case ScanPlan scan -> scan.getNativeTimestampColumnId() >= 0
                    && scan.getOutput().getTimestampColumnId() == scan.getNativeTimestampColumnId();
            case FilterPlan filter -> hasTableScanTimestamp(filter.getChild());
            case LimitPlan limit -> hasTableScanTimestamp(limit.getChild());
            case ProjectPlan project -> {
                final BoundExpression expr = project.getExpressions().getQuick(tsIdx);
                yield expr instanceof ColumnExpression col
                        && !col.isCast()
                        && project.getChild().getOutput().getColumnIndexById(col.getColumnId()) == PhysicalProperties.timestampIndex(project.getChild())
                        && hasTableScanTimestamp(project.getChild());
            }
            case SortPlan sort -> {
                final LogicalPlan child = sort.getChild();
                final int childTsIdx = PhysicalProperties.timestampIndex(child);
                if (childTsIdx < 0 || !hasTableScanTimestamp(child)) {
                    yield false;
                }
                if (sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER) {
                    yield tsIdx == childTsIdx;
                }
                yield sort.getColumnIds().size() > 0
                        && child.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0)) == childTsIdx;
            }
            case GuardedReadPlan read ->
                    hasTableScanTimestamp(read.getOpen()) && hasTableScanTimestamp(read.getFiltered());
            default -> false;
        };
    }

    /**
     * The factory of {@code plan}, which it takes on success or failure, with the plan's first execution, which the
     * session that compiles the plan instantiates.
     */
    private BatchRecordCursorFactory newFactory(RecordMetadata metadata, PhysicalPlan plan, ObjList<String> notes, int scanDirection,
                                                @Nullable TableToken updateTable, boolean hasTableScanTimestamp, boolean hasNonNullTimestamp) throws SqlException {
        final BatchExecution first;
        try {
            first = plan.instantiate(state.scope());
        } catch (Throwable th) {
            Misc.free(plan, th);
            throw th;
        }
        try {
            return new BatchRecordCursorFactory(metadata, plan, first, notes, scanDirection, updateTable, state.hasExternalDataSource,
                    hasTableScanTimestamp, hasNonNullTimestamp);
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
            Misc.free(state.assignments, th);
            state.assignments = null;
            Misc.free(input.pipeline(), th);
            throw th;
        }
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over {@code rows}: their drivers run the stages as far as
     * drivers can, down to the rows of the next sort or the groups of the next aggregate, which go on the same way, so
     * that aggregates over aggregates stay parallel however deep they nest, and through the windows whose rows the drivers
     * keep, see {@link #keepsRowsInDrivers}. One driver runs the rest of the chain, if any.
     * Takes {@code rows}, on success or failure.
     */
    PlanRows driven(DriverRows rows, int base, int top) throws SqlException {
        final RecordMetadata metadata;
        final PhysicalSource<?> gathered;
        final RoundsSpec inRounds;
        try {
            // drivers run the stages over a shared result, even one alone: those that compute the result can run them then
            final boolean isParallel = rows.getDrivers() > 1 || rows.isShared();
            // the stages of a serial stage take the chain behind them, see DriverRows#gather
            for (; top >= base && !rows.isSerial(); top--) {
                final LogicalPlan stage = state.chain.getQuick(top);
                if (segments.runsInDrivers(stage)) {
                    rows.add(stage);
                    attachLevel4RuntimeFilters(rows, stage);
                } else if (!isParallel) {
                    break;
                } else if (stage instanceof AggregatePlan plan && rows.holdsGroups(plan)
                        && !(BatchAggregatePlanner.canStream(plan) && BatchAggregatePlanner.canGroup(plan)
                        && aggregates.needsSort(plan, false) && !aggregates.needsSort(plan, true))) {
                    rows.addAggregate(plan);
                    attachLevel4RuntimeFilters(rows, plan);
                    if (aggregates.needsSort(plan, false)) {
                        return sorted(rows, plan, base, top - 1);
                    }
                } else if (stage instanceof AggregatePlan plan && BatchAggregatePlanner.canStream(plan) && BatchAggregatePlanner.canGroup(plan)) {
                    rows.addStream(plan, plan);
                    attachLevel4RuntimeFilters(rows, plan);
                    if (aggregates.needsSort(plan, true)) {
                        return sorted(rows, plan, base, top - 1);
                    }
                } else if (stage instanceof DistinctPlan distinct && BatchAggregatePlanner.distinctGroups(distinct) instanceof AggregatePlan groups) {
                    rows.addStream(groups, distinct);
                    attachLevel4RuntimeFilters(rows, distinct);
                } else if (stage instanceof SampleByPlan sample && BatchAggregatePlanner.canSample(sample)) {
                    rows.addSampleBy(sample);
                    if (sample.isFillNone()) {
                        attachLevel4RuntimeFilters(rows, sample);
                    } else {
                        return filled(rows, sample, base, top - 1);
                    }
                } else if (stage instanceof WindowPlan window && WindowSteps.isParallel(window)) {
                    final boolean keepsRows = keepsRowsInDrivers(window);
                    final boolean isUnorderedSliding = !keepsRows
                            && BatchWindowCompiler.hasSlidingFrame(window)
                            && deliveries.of(window).mode() == BatchDelivery.Mode.UNORDERED;
                    final boolean isAdaptive = !keepsRows && canRunAdaptiveWindow(window, rows);
                    final WindowSteps steps = WindowSteps.of(window, rows.metadata(), !keepsRows, rows.canReadLate(), projectedWindowColumns(window));
                    rows.compute(steps.getProjection(), state.scope());
                    for (int i = 0, n = steps.getStepCount(); i < n; i++) {
                        rows = rows.addWindowStep(steps.getStep(i), isAdaptive, isUnorderedSliding);
                    }
                    rows.endWindow(window, steps);
                    attachLevel4RuntimeFilters(rows, window);
                } else {
                    if (stage instanceof FilterPlan filter && !segments.drawsInTurns(null)
                            && !SqlExecutionRequirements.requiresLiveWalProgress(filter.getPredicate())) {
                        state.chain.setQuick(top, serialFilter(rows, filter));
                    }
                    break;
                }
            }
            if (top < base) {
                return rows;
            }
            if (isParallel && state.chain.getQuick(top) instanceof SortPlan sort && lowering.sortsInDrivers(sort)) {
                final DriverRows sortedRows = lowering.sort(sort, rows);
                try {
                    attachLevel4RuntimeFilters(sortedRows, sort);
                } catch (Throwable th) {
                    Misc.free(sortedRows, th);
                    throw th;
                }
                return driven(sortedRows, base, top - 1);
            }
            if (state.chain.getQuick(top) instanceof AggregatePlan plan) {
                final boolean isCount = LogicalPlans.isCount(plan);
                final boolean canCountFail = isCount && canCountInputFail(plan.getChild());
                if (!(isCount && rows.countsRows() && !canCountFail)
                        && BatchAggregatePlanner.canGroup(plan)
                        && (collectsGroups(plan, rows) || canCountFail)) {
                    // the only driver may be that of a serial stage, whose stages a segment cannot run
                    final LimitPlan limit = lowering.groupLimit(plan);
                    if (limit == null || rows.getDrivers() > 1) {
                        rows = DriverRows.ofInput(this, rows, plan.getChild(), rows.getDrivers());
                        return limit != null ? distinct(rows, plan, limit, base, top - 1) : grouped(rows, plan, base, top - 1);
                    }
                }
            }
            metadata = rows.metadata();
            // a SAMPLE BY that fills itself groups the gathered rows first; single-driver non-shared runs in-pipeline
            inRounds = state.chain.getQuick(top) instanceof SampleByPlan || !isParallel
                    ? null : runInRounds(state.chain.getQuick(top), metadata, null);
            assert !(inRounds instanceof FillSpec fill && !fill.isKeyed()) || rows.getDrivers() > 1;
            gathered = inRounds == null ? rows.gather() : null;
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        return inRounds != null ? inRounds(rows, inRounds, state.chain.getQuick(top), base, top - 1)
                : pipeline(gathered, metadata, base, top, null, new ObjList<>());
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over the output of {@code plan}, which a kernel runs as
     * {@code spec} says, over the rows that {@code operators} over {@code source} put out for it. Takes them, on success or
     * failure.
     */
    PlanRows inRounds(PhysicalSource<?> source, ObjList<PhysicalOperator<?>> operators, RoundsSpec spec, LogicalPlan plan, int base, int top)
            throws SqlException {
        final Subplan input;
        try {
            input = new Subplan(PhysicalPipeline.of(source, operators), spec.getBase());
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            throw th;
        }
        return inRounds(DriverRows.of(this, input, plan instanceof SampleByPlan ? plan : plan.inputAt(0), state.parallelism().getDrivers()), spec, plan, base, top);
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over the output of {@code plan}, which a kernel runs as
     * {@code spec} says over {@code rows}: the drivers that produce these push them into the kernel and run its rounds,
     * and as many run the stages above, see {@link #driven}. Takes {@code rows}, on success or failure.
     */
    private PlanRows inRounds(DriverRows rows, RoundsSpec spec, LogicalPlan plan, int base, int top) throws SqlException {
        final int drivers = rows.getDrivers();
        final PhysicalSegmentInput input;
        PhysicalSegmentRows taken = null;
        try {
            if (spec instanceof FillSpec fill && !fill.isKeyed() && drivers > 1 && rows.isOrdered() && !rows.isFannedOut()) {
                taken = rows.takeRowsFor(fill);
                input = new PhysicalAdaptiveFillInput(configuration, taken, rows.metadata(), fill);
                taken = null;
            } else {
                input = new PhysicalRoundsInput(rows.collect(spec), spec);
            }
        } catch (Throwable th) {
            Misc.free(taken, th);
            Misc.free(rows, th);
            throw th;
        }
        final DriverRows output;
        try {
            input.show(explainer.explainInRounds(plan, drivers));
            output = new DriverRows(this, input, plan, spec.getOutput(), drivers, spec.getOrder());
        } catch (Throwable th) {
            Misc.free(input, th);
            throw th;
        }
        try {
            output.setRows(spec.addOutput(output.getStages(), state.scope()), plan.getOutput());
            attachLevel4RuntimeFilters(output, plan);
        } catch (Throwable th) {
            Misc.free(output, th);
            throw th;
        }
        return driven(output, base, top);
    }

    /**
     * How a blocking kernel runs {@code stage} over rows of {@code metadata}, or null, and then this adds nothing: a LATEST
     * ON, or a parallel/keyed FILL, whose stages up to the rows with data this adds to {@code operators}, see
     * {@link BatchAggregatePlanner#parallelFill}.
     */
    private @Nullable RoundsSpec runInRounds(LogicalPlan stage, RecordMetadata metadata, @Nullable ObjList<PhysicalOperator<?>> operators)
            throws SqlException {
        return stage instanceof LatestByPlan latest ? new LatestOnSpec(this, latest, metadata) : aggregates.parallelFill(stage, metadata, operators);
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over the groups of {@code aggregate}, a GROUP BY without
     * aggregates of which {@code limit} reads the first that anyone finds: each driver of {@code rows} passes the keys on that
     * are new to it, see {@code BatchDistinct}, and one driver those that are new to all. Takes {@code rows}, unless it fails.
     */
    private PlanRows distinct(DriverRows rows, AggregatePlan aggregate, LimitPlan limit, int base, int top) throws SqlException {
        rows.addDistinct(aggregate, limit);
        final RecordMetadata metadata = rows.metadata();
        final PhysicalSource<?> gathered = rows.gather();
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            operators.add(PhysicalDistinct.ofRows(metadata, limit, gathered instanceof PhysicalSegment seg ? seg.getHandle() : null));
            operators.getLast().show(explainer.explain(aggregate).workers(1).note("merges partial groups"));
            attachLevel4RuntimeFilters(operators, metadata, aggregate);
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(gathered, th);
            throw th;
        }
        return pipeline(gathered, metadata, base, top, null, operators);
    }

    /**
     * Whether the drivers of {@code rows} find the groups of {@code aggregate}, see {@link #grouped}, rather than one over all
     * of their rows: several drivers do, and so does one that hands rows of a shared result to its readers. Single-driver
     * rounded floating-point aggregates still fix morsel boundaries on the scan while accumulating in a single-phase
     * {@code HashGroupBy} without local sinks.
     */
    private boolean collectsGroups(AggregatePlan aggregate, DriverRows rows) {
        final boolean isParallelOrShared = rows.getDrivers() > 1 || rows.isShared() || sharedResults.isProducer(aggregate);
        if (GroupSpec.isMorselOrdered(aggregate)) {
            if (isParallelOrShared) {
                return rows.fixMorsels();
            }
            if (GroupSpec.isMorselRounded(aggregate)) {
                rows.fixMorsels();
            }
            return false;
        }
        if (isParallelOrShared) {
            return true;
        }
        return !rows.isFannedOut() && rows.getStages().size() > 0 && !BatchAggregatePlanner.canStream(aggregate);
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over the groups of {@code aggregate}, which the drivers of
     * {@code rows} find, see {@code HashGroups}: drivers read the groups and run the stages above them, see
     * {@link #driven}, and one driver reads the group of an aggregate without keys. Takes {@code rows}, unless it fails.
     */
    private PlanRows grouped(DriverRows rows, AggregatePlan aggregate, int base, int top) throws SqlException {
        if (top >= base && state.chain.getQuick(top) instanceof AggregatePlan outer && isCountOverGroups(aggregate, outer)) {
            return countedGroups(rows, aggregate, outer, base, top - 1);
        }
        if (top >= base && !state.context().getCairoEngine().getBatchTestHooks().isGroupMergeFusionDeclined()) {
            final FusedGroupMatch fused = matchFusedGroups(aggregate, rows.metadata(), base, top);
            if (fused != null) {
                return fusedGroups(rows, aggregate, fused, base);
            }
        }
        final int inputDrivers = rows.getDrivers();
        final int drivers = inputDrivers > 1 ? state.parallelism().getDrivers() : 1;
        final boolean isParallelOrShared = inputDrivers > 1 || rows.isShared();
        final LimitPlan aggLimit = lowering.aggregateGroupLimit(aggregate);
        final GroupSpec spec = GroupSpec.of(aggregate, rows.metadata(), aggLimit == null ? state.rowNumbers.get(aggregate) : null);
        final PhysicalHashGroups groups = aggLimit != null
                ? PhysicalHashGroups.ofLimited(spec, aggLimit)
                : new PhysicalHashGroups(spec);
        final PhysicalSegment segment;
        try {
            segment = rows.collect(groups);
        } catch (Throwable th) {
            Misc.free(groups, th);
            throw th;
        }
        final ExplainNode label = explainer.explain(aggregate);
        if (groups.getSpec().isMorselOrdered() && isParallelOrShared) {
            label.note("merges the partial states of the morsels in scan order");
        } else if (inputDrivers > 1) {
            label.note("merges partial groups");
        }
        if (!aggregate.isSingleGroup() && (drivers > 1 || sharedResults.isProducer(aggregate) || feedsSharedProducer(base, top))) {
            label.workers(drivers);
            final DriverRows result = DriverRows.ofGroups(this, segment, groups, aggregate, label, drivers);
            try {
                attachLevel4RuntimeFilters(result, aggregate);
            } catch (Throwable th) {
                Misc.free(result, th);
                throw th;
            }
            return aggregates.needsSort(aggregate, false) ? sorted(result, aggregate, base, top) : driven(result, base, top);
        }
        label.workers(1);
        PhysicalHashGroupBy result = null;
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            result = new PhysicalHashGroupBy(groups, segment.getHandle());
            result.show(label);
            operators.add(result);
            result = null;
            if (aggregates.needsSort(aggregate, false)) {
                operators.add(aggregates.streamSort(aggregate, groups.getSpec().getMetadata()));
            }
            attachLevel4RuntimeFilters(operators, groups.getSpec().getMetadata(), aggregate);
        } catch (Throwable th) {
            if (result != null) {
                Misc.free(result, th);
            } else if (operators.size() == 0) {
                Misc.free(groups, th);
            }
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return pipeline(segment, groups.getSpec().getMetadata(), base, top, null, operators);
    }

    /**
     * Lowers a single-group {@code count()} {@code outer} directly over a keyed aggregate {@code inner} with no
     * aggregates into a 2-segment plan: parallel drivers run {@code inner} in count-only mode and a single worker
     * emits the merged distinct group count in O(1) without retaining partitions or reading keys back out.
     */
    private PlanRows countedGroups(DriverRows rows, AggregatePlan inner, AggregatePlan outer, int base, int top) throws SqlException {
        final int drivers = rows.getDrivers();
        final PhysicalHashGroups groups = new PhysicalHashGroups(GroupSpec.ofCountOnly(inner, rows.metadata()));
        final PhysicalSegment segment;
        try {
            segment = rows.collect(groups);
        } catch (Throwable th) {
            Misc.free(groups, th);
            throw th;
        }
        final RecordMetadata outerMetadata = rowCountMetadata(outer);
        final ExplainNode label = subqueries.withSubqueries(
                explainer.explain(outer).detail("keys", printer.groupingKeysText(inner)),
                inner
        ).workers(1);
        if (drivers > 1) {
            label.note("counts merged groups");
        }
        PhysicalHashGroupBy result = null;
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            result = PhysicalHashGroupBy.ofGroupCount(groups, outerMetadata.getColumnCount(), segment.getHandle());
            result.show(label);
            operators.add(result);
            result = null;
            attachLevel4RuntimeFilters(operators, outerMetadata, outer);
        } catch (Throwable th) {
            if (result != null) {
                Misc.free(result, th);
            } else if (operators.size() == 0) {
                Misc.free(groups, th);
            }
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return pipeline(segment, outerMetadata, base, top, null, operators);
    }

    private boolean isCountOverGroups(AggregatePlan inner, AggregatePlan outer) {
        return BatchAggregateCompiler.isRowCountOnly(outer)
                && !inner.isSingleGroup()
                && !inner.hasGroupingSets()
                && inner.getAggregates().size() == 0
                && !sharedResults.isProducer(inner)
                && !state.hasLevel4RuntimeFilters(inner)
                && !aggregates.needsSort(inner, false);
    }

    /**
     * Lowers a narrow per-partition fused {@code HashGroups -> Top-N} or {@code HashGroups -> unkeyed outer agg}
     * over parallel/single-driver {@code rows}: each worker merges a partition L2-hot, streams it directly into the
     * fused consumer, and destroys the partition immediately without retaining partitions or running
     * {@code HashGroupsReader}.
     */
    private PlanRows fusedGroups(DriverRows rows, AggregatePlan inner, FusedGroupMatch match, int base) throws SqlException {
        final int drivers = rows.getDrivers();
        final PhysicalHashGroups groups = match.groups;
        final PhysicalSegment segment;
        try {
            segment = rows.collect(groups);
        } catch (Throwable th) {
            Misc.free(groups, th);
            throw th;
        }
        final ExplainNode label = subqueries.withSubqueries(
                explainer.explain(match.topPlan).detail("keys", printer.groupingKeysText(inner)),
                inner
        ).workers(1);
        label.appendNote(match.isTopN ? "fuses partition merge into top-N" : "fuses partition merge into outer aggregate");
        if (drivers > 1) {
            label.appendNote("merges partial groups");
        }
        PhysicalHashGroupBy result = null;
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        try {
            result = new PhysicalHashGroupBy(groups, segment.getHandle());
            result.show(label);
            operators.add(result);
            result = null;
            attachLevel4RuntimeFilters(operators, match.outputMetadata, match.topPlan);
        } catch (Throwable th) {
            if (result != null) {
                Misc.free(result, th);
            } else if (operators.size() == 0) {
                Misc.free(groups, th);
            }
            Misc.freeObjList(operators, th);
            Misc.free(segment, th);
            throw th;
        }
        return pipeline(segment, match.outputMetadata, base, match.nextTop, null, operators);
    }

    private @Nullable FusedGroupMatch matchFusedGroups(AggregatePlan inner, RecordMetadata inputMeta, int base, int top)
            throws SqlException {
        if (top < base
                || inner.isSingleGroup()
                || inner.hasGroupingSets()
                || sharedResults.isProducer(inner)
                || state.hasLevel4RuntimeFilters(inner)
                || aggregates.needsSort(inner, false)
                || state.rowNumbers.get(inner) != null
                || BatchAggregateCompiler.isRowCountOnly(inner)
                || BatchAggregateCompiler.isSymbolDistinctCountOnly(inner)) {
            return null;
        }
        int cursor = top;
        ProjectPlan preProj = null;
        IntList preMap = null;
        if (state.chain.getQuick(cursor) instanceof ProjectPlan proj) {
            if (sharedResults.isProducer(proj)
                    || state.hasLevel4RuntimeFilters(proj)
                    || hasUnstableStage(proj)
                    || hasWalWait(proj)) {
                return null;
            }
            preMap = extractPurePassThrough(proj, inner.getOutput());
            if (preMap == null) {
                return null;
            }
            preProj = proj;
            cursor--;
            if (cursor < base) {
                return null;
            }
        }
        final LogicalPlan consumer = state.chain.getQuick(cursor);
        if (consumer instanceof SortPlan sort) {
            return matchFusedTopN(inner, inputMeta, preProj, preMap, sort, cursor);
        }
        if (consumer instanceof AggregatePlan outer) {
            return matchFusedOuterAgg(inner, inputMeta, preProj, preMap, outer, cursor);
        }
        return null;
    }

    private @Nullable FusedGroupMatch matchFusedTopN(
            AggregatePlan inner,
            RecordMetadata inputMeta,
            @Nullable ProjectPlan preProj,
            @Nullable IntList preMap,
            SortPlan sort,
            int sortIdx
    ) throws SqlException {
        if (!sort.requiresSort()
                || sort.isReversal()
                || sharedResults.isProducer(sort)
                || state.hasLevel4RuntimeFilters(sort)
                || lowering.sortPayload(sort) != null) {
            return null;
        }
        final LimitPlan limit = lowering.sortLimit(sort);
        if (limit == null
                || BatchOpen.canSuspend(limit.getLo(), limit.getHi())
                || PlanRules.readsSubquery(limit.getLo())
                || (limit.getHi() != null && PlanRules.readsSubquery(limit.getHi()))) {
            return null;
        }
        final LimitBounds.Values bounds = BatchOperatorLowering.constantBounds(limit);
        if (bounds == null
                || !bounds.isFirstN()
                || bounds.getHi() > MAX_FUSED_TOPN_LIMIT
                || bounds.getSkipLast() != 0) {
            return null;
        }
        final ObjList<FunctionExpression> innerAggs = inner.getAggregates();
        for (int i = 0, n = innerAggs.size(); i < n; i++) {
            if (BatchAggregateCompiler.canFinishFail(innerAggs.getQuick(i), inner.getChild())) {
                return null;
            }
        }
        final GroupSpec innerSpec = GroupSpec.of(inner, inputMeta);
        if (!innerSpec.isRetainable()
                || !innerSpec.hasIdentityNativeColumns()
                || innerSpec.textLimits() != null
                || innerSpec.hasRecordColumns()) {
            return null;
        }
        final RecordMetadata innerMeta = innerSpec.getMetadata();
        final OutputSchema sortInput = sort.getChild().getOutput();
        final int keyCount = sort.getColumnIds().size();
        if (keyCount == 0) {
            return null;
        }
        final IntList sortKeys = new IntList(keyCount);
        for (int i = 0; i < keyCount; i++) {
            final int childCol = sortInput.getColumnIndexById(sort.getColumnIds().getQuick(i));
            if (childCol < 0) {
                return null;
            }
            final int innerCol = preMap != null ? preMap.getQuick(childCol) : childCol;
            if (!isSupportedFusedSortKey(innerSpec, innerCol)) {
                return null;
            }
            final boolean isDesc = sort.getDirections().getQuick(i) == SortDirection.DESCENDING;
            final NullPlacement placement = sort.getNullPlacement(i);
            sortKeys.add(placement != null
                    ? SortColumn.encode(innerCol, isDesc, placement == NullPlacement.FIRST)
                    : SortColumn.encode(innerCol, isDesc));
        }
        final IntList outputColumns;
        final GenericRecordMetadata outMeta;
        if (preProj != null) {
            assert preMap != null;
            outputColumns = preMap;
            outMeta = projectedMetadata(innerMeta, preProj, preMap);
        } else {
            final int innerCols = innerMeta.getColumnCount();
            outputColumns = new IntList(innerCols);
            for (int i = 0; i < innerCols; i++) {
                outputColumns.add(i);
            }
            outMeta = GenericRecordMetadata.copyOfNew(innerMeta);
        }
        outMeta.setTimestampIndex(PhysicalProperties.timestampIndex(sort));
        final PhysicalHashGroups groups = PhysicalHashGroups.ofTopN(innerSpec, sortKeys, outputColumns, limit);
        return new FusedGroupMatch(groups, outMeta, sort, sortIdx - 1, true);
    }

    private @Nullable FusedGroupMatch matchFusedOuterAgg(
            AggregatePlan inner,
            RecordMetadata inputMeta,
            @Nullable ProjectPlan preProj,
            @Nullable IntList preMap,
            AggregatePlan outer,
            int outerIdx
    ) throws SqlException {
        if (!outer.isSingleGroup()
                || outer.hasGroupingSets()
                || outer.getAggregates().size() == 0) {
            return null;
        }
        final ObjList<FunctionExpression> calls = outer.getAggregates();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression rawCall = calls.getQuick(i);
            final FunctionExpression baseCall = rawCall.withoutAggregateFilters();
            if (AggregateFilters.condition(rawCall, baseCall.getArgumentCount()) != null) {
                return null;
            }
            final AggregateLowering.Family family = baseCall.getOverload().getAggregateLowering();
            if (!isCombinableOuterFamily(family)) {
                return null;
            }
            for (int a = 0, argCount = baseCall.getArgumentCount(); a < argCount; a++) {
                if (!(baseCall.argumentAt(a) instanceof ColumnExpression col && !col.isCast())) {
                    return null;
                }
            }
        }
        final ObjList<FunctionExpression> innerAggs = inner.getAggregates();
        for (int i = 0, n = innerAggs.size(); i < n; i++) {
            if (BatchAggregateCompiler.canFinishFail(innerAggs.getQuick(i), inner.getChild())) {
                return null;
            }
        }
        final GroupSpec innerSpec = GroupSpec.of(inner, inputMeta);
        if (!innerSpec.isRetainable()
                || !innerSpec.hasIdentityNativeColumns()
                || innerSpec.textLimits() != null
                || innerSpec.hasRecordColumns()) {
            return null;
        }
        final RecordMetadata innerMeta = innerSpec.getMetadata();
        final RecordMetadata outerInputMeta = preProj != null ? projectedMetadata(innerMeta, preProj, preMap) : innerMeta;
        final GroupSpec outerSpec = GroupSpec.of(outer, outerInputMeta);
        if (outerSpec.hasProjection()
                || !outerSpec.isRetainable()
                || outerSpec.getSetCount() != 1
                || outerSpec.textLimits() != null
                || outerSpec.hasRecordColumns()) {
            return null;
        }
        final IntList outerArgs = outerSpec.getArgumentColumns();
        for (int i = 0, n = outerArgs.size(); i < n; i++) {
            final int argCol = outerArgs.getQuick(i);
            if (ColumnType.isSymbol(outerInputMeta.getColumnType(argCol))) {
                final int innerCol = preMap != null ? preMap.getQuick(argCol) : argCol;
                if (!innerSpec.isPassThroughStaticSymbol(innerCol)) {
                    return null;
                }
            }
        }
        final IntList inputMap = preMap != null ? preMap : new IntList(0);
        final PhysicalHashGroups groups = PhysicalHashGroups.ofOuterAgg(innerSpec, outerSpec, inputMap);
        return new FusedGroupMatch(groups, outerSpec.getMetadata(), outer, outerIdx - 1, false);
    }

    private static @Nullable IntList extractPurePassThrough(ProjectPlan proj, OutputSchema childOutput) {
        if (proj.hasUpdateConversions()) {
            return null;
        }
        final ObjList<BoundExpression> exprs = proj.getExpressions();
        final IntList map = new IntList(exprs.size());
        for (int i = 0, n = exprs.size(); i < n; i++) {
            if (!(exprs.getQuick(i) instanceof ColumnExpression col) || col.isCast()) {
                return null;
            }
            final int idx = childOutput.getColumnIndexById(col.getColumnId());
            if (idx < 0) {
                return null;
            }
            map.add(idx);
        }
        return map;
    }

    private static boolean isForwardOnlyLimit(LimitPlan limit) {
        final LimitBounds.Values bounds = BatchOperatorLowering.constantBounds(limit);
        return bounds != null && bounds.isFirstN();
    }

    private static boolean isCombinableOuterFamily(@Nullable AggregateLowering.Family family) {
        if (family == null) {
            return false;
        }
        return switch (family) {
            case COUNT_STAR, COUNT, SUM, MIN, MAX, AVG, AVG_RESCALE,
                 BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR,
                 VAR_POP, VAR_SAMP, STDDEV_POP, STDDEV_SAMP -> true;
            default -> false;
        };
    }

    private static boolean isSupportedFusedSortKey(GroupSpec innerSpec, int col) {
        final int type = innerSpec.getMetadata().getColumnType(col);
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR,
                 ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.IPv4, ColumnType.UUID,
                 ColumnType.LONG256, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                 ColumnType.GEOLONG, ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.VARCHAR, ColumnType.STRING -> true;
            case ColumnType.SYMBOL -> innerSpec.isPassThroughStaticSymbol(col);
            default -> false;
        };
    }

    private static GenericRecordMetadata projectedMetadata(RecordMetadata base, ProjectPlan proj, IntList map) {
        final GenericRecordMetadata out = new GenericRecordMetadata();
        for (int i = 0, n = map.size(); i < n; i++) {
            out.add(TableColumnMetadata.copyOf(base, map.getQuick(i), PlanRules.uniqueName(out, LogicalPlans.outputColumnName(proj, i))));
        }
        return out;
    }

    private static RecordMetadata rowCountMetadata(AggregatePlan outer) {
        final OutputSchema output = outer.getOutput();
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            metadata.add(new TableColumnMetadata(PlanRules.uniqueName(metadata, LogicalPlans.outputColumnName(outer, i)), output.getColumnType(i)));
        }
        return metadata;
    }

    boolean feedsSharedProducer(int base, int top) {
        for (int i = top; i >= base; i--) {
            if (sharedResults.isProducer(state.chain.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over {@code rows}, the groups of {@code sample}, and the fill
     * that it states, if any. Takes {@code rows}, on success or failure.
     */
    PlanRows sampled(DriverRows rows, SampleByPlan sample, int base, int top) throws SqlException {
        if (sample.isFillNone()) {
            return driven(rows, base, top);
        }
        try {
            return filled(rows, sample, base, top);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over the fill that {@code sample} states over {@code rows}, its
     * groups: drivers fill in parallel via {@code KeyedFill} for keyed fills and non-brief parallel unkeyed fills, while
     * single-threaded and brief-LIMIT unkeyed fills stream directly through {@code BatchFill}. Takes {@code rows}, unless it fails.
     */
    private PlanRows filled(DriverRows rows, SampleByPlan sample, int base, int top) throws SqlException {
        final FillSpec fill = FillSpec.ofSampleBy(sample, rows.metadata());
        final boolean isBrief = deliveries.of(sample).isBrief();
        if (fill.isKeyed()) {
            if (rows.getDrivers() > 1 || rows.isShared()) {
                return inRounds(rows, fill, sample, base, top);
            }
            final PhysicalSource<?> gathered = rows.gather();
            final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
            final RecordMetadata metadata;
            try {
                metadata = lowerInRounds(fill, sample, null, operators);
                attachLevel4RuntimeFilters(operators, metadata, sample);
            } catch (Throwable th) {
                Misc.freeObjList(operators, th);
                Misc.free(gathered, th);
                throw th;
            }
            return pipeline(gathered, metadata, base, top, null, operators);
        }
        assert !rows.isShared() || !state.parallelism().isParallel() || rows.getDrivers() > 1;
        final boolean hasObservedInput = JoinStepRules.hasObservedDrivingPlan(sample.getChild(), state.observedDrivingPlans);
        if (rows.getDrivers() > 1 && !isBrief && !hasObservedInput) {
            return inRounds(rows, fill, sample, base, top);
        }
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        final RecordMetadata metadata;
        final PhysicalSource<?> gathered;
        try {
            metadata = aggregates.fill(fill, operators);
            PhysicalOperator.joinLast(operators, 0);
            final ExplainNode node = explainer.explainFill(sample);
            if (state.parallelism().isParallel() && isBrief && state.parallelism().isSerialNoted()) {
                node.note("streams buckets for a small LIMIT");
            }
            operators.getLast().show(node);
            attachLevel4RuntimeFilters(operators, metadata, sample);
            gathered = rows.gather();
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            throw th;
        }
        return pipeline(gathered, metadata, base, top, null, operators);
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} over {@code rows}, the groups of {@code aggregate}, which a
     * consumer reads in the order of its stream key, and which come in another. Takes {@code rows}, on success or failure.
     */
    PlanRows sorted(DriverRows rows, AggregatePlan aggregate, int base, int top) throws SqlException {
        final RecordMetadata metadata = rows.metadata();
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>();
        final PhysicalSource<?> gathered;
        try {
            operators.add(aggregates.streamSort(aggregate, metadata));
            gathered = rows.gather();
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(rows, th);
            throw th;
        }
        return pipeline(gathered, metadata, base, top, null, operators);
    }

    /**
     * Whether the drivers of a fan-out run the chain from {@code top} down, rather than the one driver of the serial stage
     * below it: a keyed aggregate, or a sort or a window that keeps many rows, or a join in drivers reads the rows,
     * through no more than filters and projections that drivers run, and they find its groups, keep its rows or join them.
     * The serial stage alone then runs on one driver, as they claim its batches in turn, see {@code FanOutInput}.
     * {@code hasRowIds}: it hands on the row ids of a scan, see {@link PhysicalSource#rowIdScan()}.
     */
    private boolean fansOut(int base, int top, boolean hasRowIds) {
        final int first = top;
        while (top >= base && segments.runsInDrivers(state.chain.getQuick(top))) {
            top--;
        }
        if (top < base) {
            return state.isReadInDrivers && first >= base;
        }
        return switch (state.chain.getQuick(top)) {
            case AggregatePlan aggregate -> !aggregate.isSingleGroup() && BatchAggregatePlanner.canGroup(aggregate);
            case SortPlan sort -> {
                final LimitPlan limit = lowering.sortLimit(sort);
                // one driver turns a mirrored input round without a sort
                yield lowering.sortsInDrivers(sort) && (limit == null || !BatchOperatorLowering.keepsFewRows(limit))
                        && !lowering.tieOrder(sort, hasRowIds).isMirrored();
            }
            case WindowPlan window -> keepsRowsInDrivers(window)
                    || WindowSteps.isParallel(window)
                    && BatchWindowCompiler.hasSlidingFrame(window)
                    && deliveries.of(window).mode() == BatchDelivery.Mode.UNORDERED;
            default -> false;
        };
    }

    /**
     * Whether the drivers that put out the rows of {@code window}'s input must keep them to compute the results
     * together, see {@code StoredWindow}. Streamable windows — including unordered sliding frames under aggregates —
     * route through {@code StreamedWindow} or {@link io.questdb.griffin.batch.window.PhysicalAdaptiveWindowInput} so
     * they adaptively parallelize when memory allows and stream cleanly under tight memory budgets.
     */
    boolean keepsRowsInDrivers(WindowPlan window) {
        return WindowSteps.isParallel(window) && !BatchOperatorLowering.isStreamed(window);
    }

    /**
     * Whether a streamed window step may adaptively switch to parallel {@code StoredWindow} execution at open time
     * when input size exceeds the crossover threshold and memory headroom permits: requires multiple drivers and no
     * non-sorting LIMIT above the window so single-threaded and LIMIT queries stay on pure zero-tax streaming.
     */
    boolean canRunAdaptiveWindow(WindowPlan window, DriverRows rows) {
        return rows.getDrivers() > 1
                && BatchOperatorLowering.isStreamed(window)
                && WindowSteps.isParallel(window)
                && !deliveries.of(window).isLimited()
                && !rows.holdsPartitions(window);
    }

    /**
     * Output column indices of {@code window} actually read by its sole direct parent {@link ProjectPlan},
     * or {@code null} when every column must be preserved (e.g., shared result, non-project parent, or subquery).
     */
    @Nullable IntHashSet projectedWindowColumns(WindowPlan window) {
        if (sharedResults.isProducer(window)) {
            return null;
        }
        ProjectPlan project = null;
        for (int i = state.chain.size() - 1; i > 0; i--) {
            if (state.chain.getQuick(i) == window) {
                int parent = i - 1;
                while (parent >= 0 && state.chain.getQuick(parent) instanceof LimitPlan limit && limit.getChild() == state.chain.getQuick(parent + 1)) {
                    if (sharedResults.isProducer(limit)) {
                        return null;
                    }
                    parent--;
                }
                if (parent >= 0 && state.chain.getQuick(parent) instanceof ProjectPlan candidate
                        && candidate.getChild() == state.chain.getQuick(parent + 1)
                        && !sharedResults.isProducer(candidate)) {
                    project = candidate;
                }
                break;
            }
        }
        if (project == null) {
            return null;
        }
        final ObjList<BoundExpression> exprs = project.getExpressions();
        for (int i = 0, n = exprs.size(); i < n; i++) {
            if (!exprs.getQuick(i).walk(cursorCheck)) {
                return null;
            }
        }
        windowReadIdList.clear();
        windowReadIds.collectReadIds(project, windowReadIdList);
        final OutputSchema out = window.getOutput();
        windowUsedOutputs.clear();
        for (int i = 0, n = windowReadIdList.size(); i < n; i++) {
            final int idx = out.getColumnIndexById(windowReadIdList.getQuick(i));
            if (idx >= 0) {
                windowUsedOutputs.add(idx);
            }
        }
        return windowUsedOutputs;
    }

    /**
     * Lowers the chain from {@code top} down to {@code base} into operators over the source, after {@code operators},
     * as one pipeline that owns the source and the operators, on success or failure, up to the first rows that a fan-out
     * hands to drivers, see {@link #fansOut}. The stages may read a source that is a driver segment.
     */
    PlanRows pipeline(PhysicalSource<?> source, RecordMetadata metadata, int base, int top, @Nullable ScanPlan scan,
                      ObjList<PhysicalOperator<?>> operators) throws SqlException {
        return pipeline(source, metadata, base, top, scan, operators, true);
    }

    /**
     * Lowers stages {@code base..top} strictly on one driver without fanning out into parallel segments,
     * preserving {@code source} as the pipeline's direct source.
     */
    Subplan pipelineSerial(PhysicalSource<?> source, RecordMetadata metadata, int base, int top) throws SqlException {
        return pipeline(source, metadata, base, top, null, new ObjList<>(), false).serial();
    }

    private PlanRows pipeline(PhysicalSource<?> source, RecordMetadata metadata, int base, int top, @Nullable ScanPlan scan,
                              ObjList<PhysicalOperator<?>> operators, boolean allowFanOut) throws SqlException {
        final PhysicalSegment segment = source instanceof PhysicalSegment driven ? driven : null;
        final Subplan serial;
        RoundsSpec inRounds = null;
        int drivenTop = -1;
        // the SAMPLE BY whose buckets the drivers group, when the serial stage finds these, see BatchAggregatePlanner#addBuckets
        SampleByPlan sampled = null;
        try {
            for (int i = top; i >= base; i--) {
                // Skip a filter already folded into scan's access path or residual before checking
                // fan-out: drivers lower with scan == null and would re-lower a folded filter whose
                // columns may already be pruned (e.g. Empty Scan or indexed/serial-residual scan).
                if (state.chain.getQuick(i) instanceof FilterPlan filter && BatchOperatorLowering.isScanResidual(filter, scan)) {
                    attachLevel4RuntimeFilters(operators, metadata, filter);
                    continue;
                }
                if (allowFanOut && state.parallelism().isParallel() && !PhysicalPipeline.hasDeferredProjection(source, operators)) {
                    if (fansOut(base, i, source.rowIdScan() != null && ChainTraits.ofPhysical(operators).isKeepingRowIds())) {
                        drivenTop = i;
                        break;
                    }
                    if (state.chain.getQuick(i) instanceof SampleByPlan sample && BatchAggregatePlanner.canRunInDrivers(sample)
                            && !((deliveries.of(sample).isLimited() || !sample.isFillNone() && !FillSpec.isKeyed(sample, metadata))
                            && JoinStepRules.hasObservedDrivingPlan(sample.getChild(), state.observedDrivingPlans))) {
                        if (!BatchAggregatePlanner.canSample(sample)) {
                            metadata = aggregates.addBuckets(sample, metadata, operators);
                            operators.getLast().joinNext();
                            sampled = sample;
                        }
                        drivenTop = i;
                        break;
                    }
                }
                final LogicalPlan stage = state.chain.getQuick(i);
                // Do not let RowCount skip executing a fallible upstream pipeline via reportedSize()/calculateSize().
                if (stage instanceof AggregatePlan countAgg && LogicalPlans.isCount(countAgg) && canCountInputFail(countAgg.getChild())) {
                    drivenTop = i;
                    break;
                }
                final boolean hasUnionProjection = i == top && operators.size() == 0 && source.hasDeferredProjection()
                        && !(stage instanceof ProjectPlan project && lowering.isSortPayload(project));
                final int groupTop = lowering.orderSensitiveTop(i, base, hasUnionProjection);
                inRounds = runInRounds(stage, metadata, operators);
                if (inRounds != null) {
                    final boolean isInlineAllowed = !(inRounds instanceof FillSpec fill) || fill.isKeyed();
                    if (!allowFanOut || !state.parallelism().isParallel() || isInlineAllowed && segment != null && operators.size() == 0 && segment.getDrivers() == 1) {
                        final Handle<DriverSegment> segHandle = segment != null && operators.size() == 0 ? segment.getHandle() : null;
                        metadata = lowerInRounds(inRounds, stage, segHandle, operators);
                        attachLevel4RuntimeFilters(operators, metadata, stage);
                        inRounds = null;
                        continue;
                    }
                    drivenTop = i;
                    break;
                }
                final boolean deferResult = (groupTop < i || stage instanceof ProjectPlan)
                        && hasUnstableStage(stage) && feedsResult(state.chain.getQuick(groupTop));
                if (i > base && stage instanceof AggregatePlan inner && state.chain.getQuick(i - 1) instanceof AggregatePlan outer
                        && isCountOverGroups(inner, outer) && !BatchAggregatePlanner.canStream(inner)
                        && lowering.groupLimit(inner) == null && !hasUnionProjection && groupTop == i && !deferResult) {
                    final GroupSpec spec = GroupSpec.ofCountOnly(inner, metadata);
                    final RecordMetadata outerMetadata = rowCountMetadata(outer);
                    final int start = operators.size();
                    spec.addProjection(operators, state.scope());
                    PhysicalHashGroups groups = null;
                    try {
                        groups = new PhysicalHashGroups(spec);
                        final PhysicalHashGroupBy groupBy = PhysicalHashGroupBy.ofGroupCount(groups, outerMetadata.getColumnCount(), null);
                        groups = null;
                        operators.add(groupBy);
                    } catch (Throwable th) {
                        Misc.free(groups, th);
                        throw th;
                    }
                    PhysicalOperator.joinLast(operators, start);
                    operators.getLast().show(
                            subqueries.withSubqueries(
                                    explainer.explain(outer).detail("keys", printer.groupingKeysText(inner)).choice(aggregates.serialChoice(inner)),
                                    inner
                            )
                    );
                    metadata = outerMetadata;
                    i--;
                    attachLevel4RuntimeFilters(operators, metadata, outer);
                } else if (i > base && stage instanceof AggregatePlan inner && !BatchAggregatePlanner.canStream(inner)
                        && lowering.groupLimit(inner) == null && !hasUnionProjection && groupTop == i && !deferResult
                        && !state.context().getCairoEngine().getBatchTestHooks().isGroupMergeFusionDeclined()) {
                    final FusedGroupMatch fused = matchFusedGroups(inner, metadata, base, i - 1);
                    if (fused != null) {
                        final int start = operators.size();
                        PhysicalHashGroups fusedGroups = fused.groups;
                        try {
                            fusedGroups.getSpec().addProjection(operators, state.scope());
                            final PhysicalHashGroupBy groupBy = new PhysicalHashGroupBy(fusedGroups, null);
                            fusedGroups = null;
                            operators.add(groupBy);
                        } catch (Throwable th) {
                            Misc.free(fusedGroups, th);
                            throw th;
                        }
                        PhysicalOperator.joinLast(operators, start);
                        operators.getLast().show(
                                subqueries.withSubqueries(
                                        explainer.explain(fused.topPlan)
                                                .detail("keys", printer.groupingKeysText(inner))
                                                .appendNote(fused.isTopN ? "fuses partition merge into top-N" : "fuses partition merge into outer aggregate")
                                                .choice(aggregates.serialChoice(inner)),
                                        inner
                                )
                        );
                        metadata = fused.outputMetadata;
                        i = fused.nextTop + 1;
                        attachLevel4RuntimeFilters(operators, metadata, fused.topPlan);
                    } else {
                        metadata = lowering.lower(stage, scan, segment, metadata, operators, true);
                        attachLevel4RuntimeFilters(operators, metadata, stage);
                    }
                } else if (groupTop < i || hasUnionProjection || deferResult) {
                    metadata = lowering.lowerOrderSensitive(i, groupTop, scan, segment, metadata, operators, hasUnionProjection || deferResult);
                    i = groupTop;
                    attachLevel4RuntimeFilters(operators, metadata, state.chain.getQuick(i));
                } else {
                    metadata = lowering.lower(stage, scan, segment, metadata, operators, true);
                    attachLevel4RuntimeFilters(operators, metadata, stage);
                }
            }
            serial = inRounds == null ? new Subplan(PhysicalPipeline.of(source, operators), metadata) : null;
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(source, th);
            throw th;
        }
        return inRounds != null ? inRounds(source, operators, inRounds, state.chain.getQuick(drivenTop), base, drivenTop - 1)
                : drivenTop < 0 ? serial : finishDriven(serial, base, drivenTop, sampled, allowFanOut);
    }

    static boolean canProjectFail(ProjectPlan project) {
        if (project.hasUpdateConversions()) {
            return true;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (project.hasValueFacts() ? project.canValueFail(i)
                    : BatchFallibility.canFail(project.getChild(), expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether evaluating {@code plan} can raise a runtime error on row values or open-time bounds.
     * Used to keep {@code SELECT count()} and early-exit {@code count_distinct(sym)} from skipping fallible inputs.
     */
    public static boolean canInputFail(LogicalPlan plan) {
        return canCountInputFail(plan, null);
    }

    /**
     * Whether evaluating {@code plan} can raise a runtime error on row values or open-time bounds so
     * {@code SELECT count()} must execute it instead of taking its row count from {@code calculateSize()}/{@code reportedSize()}.
     */
    private boolean canCountInputFail(LogicalPlan plan) {
        return canCountInputFail(plan, timeSteps);
    }

    private static boolean canCountInputFail(LogicalPlan plan, @Nullable TimeStepPlanner timeSteps) {
        return switch (plan) {
            case ScanPlan scan -> (scan.getResidual() != null && BatchFallibility.canFail(scan, scan.getResidual()))
                    || (scan.getFrameResidual() != null && BatchFallibility.canFail(scan, scan.getFrameResidual()))
                    || TimeStepPlanner.canUnnestFail(scan, scan.getCountedUnnest());
            case FunctionSourcePlan source -> timeSteps == null || timeSteps.canFunctionSourceFail(source);
            case FilterPlan filter ->
                    BatchFallibility.canFail(filter.getChild(), filter.getPredicate()) || canCountInputFail(filter.getChild(), timeSteps);
            case ProjectPlan project -> canProjectFail(project) || canCountInputFail(project.getChild(), timeSteps);
            case SortPlan sort -> canCountInputFail(sort.getChild(), timeSteps);
            case LimitPlan limit -> (limit.getLo() != null && BatchFallibility.canFail(limit.getChild(), limit.getLo()))
                    || (limit.getHi() != null && BatchFallibility.canFail(limit.getChild(), limit.getHi()))
                    || (limit.getHi() != null && BatchOperatorLowering.constantBounds(limit) == null)
                    || canCountInputFail(limit.getChild(), timeSteps);
            case JoinPlan join -> timeSteps != null
                    ? timeSteps.canStepsFail(join, join.getOrderedInputs().size())
                    : TimeStepPlanner.canStepsFail(join, join.getOrderedInputs().size(), null);
            case WindowJoinPlan wj -> canWindowJoinFail(wj, timeSteps);
            case HorizonJoinPlan horizon -> canHorizonJoinFail(horizon, timeSteps);
            case WindowPlan window -> canWindowFail(window, timeSteps);
            case SetOperationPlan setOp -> setOp.isCastRequired()
                    || canCountInputFail(setOp.getLeft(), timeSteps) || canCountInputFail(setOp.getRight(), timeSteps);
            case GuardedReadPlan guarded -> BatchFallibility.canFail(guarded.getOpen(), guarded.getGuard())
                    || canCountInputFail(guarded.getFiltered(), timeSteps) || canCountInputFail(guarded.getOpen(), timeSteps);
            case ReadPlan read -> canCountInputFail(read.getTarget(), timeSteps);
            case AggregatePlan agg -> canAggregateFail(agg, timeSteps);
            case DistinctPlan distinct -> canCountInputFail(distinct.getChild(), timeSteps);
            case LatestByPlan latest -> canCountInputFail(latest.getChild(), timeSteps);
            case SampleByPlan sample -> canSampleByFail(sample, timeSteps);
            // Streaming FILL can fail on NULL designated timestamps, bucket underflow below LONG_NULL + 1,
            // out-of-order timestamps under FILL(LINEAR), or open-time FROM/TO/OFFSET checks.
            case FillPlan _ -> true;
            default -> true;
        };
    }

    private static boolean canAggregateFail(AggregatePlan agg, @Nullable TimeStepPlanner timeSteps) {
        final LogicalPlan child = agg.getChild();
        if (canCountInputFail(child, timeSteps)) {
            return true;
        }
        final ObjList<BoundExpression> groupExprs = agg.getGroupingExpressions();
        for (int i = 0, n = groupExprs.size(); i < n; i++) {
            if (BatchFallibility.canFail(child, groupExprs.getQuick(i))) {
                return true;
            }
        }
        final ObjList<FunctionExpression> aggs = agg.getAggregates();
        for (int i = 0, n = aggs.size(); i < n; i++) {
            if (canAggregateCallFail(aggs.getQuick(i), child)) {
                return true;
            }
        }
        return false;
    }

    private static boolean canAggregateCallFail(FunctionExpression fn, LogicalPlan child) {
        if (BatchAggregateCompiler.canFinishFail(fn, child)
                || BatchAggregateCompiler.limitsTexts(fn)
                || fn.getUnsupportedInterpolationFunction() != null) {
            return true;
        }
        final FunctionExpression base = fn.withoutAggregateFilters();
        final AggregateLowering.Family family = base.getOverload().getAggregateLowering();
        if (family == AggregateLowering.Family.ARRAY_AGG
                || family == AggregateLowering.Family.ARRAY_ELEM_AVG
                || family == AggregateLowering.Family.ARRAY_ELEM_MAX
                || family == AggregateLowering.Family.ARRAY_ELEM_MIN
                || family == AggregateLowering.Family.ARRAY_ELEM_SUM
                || BatchFallibility.hasMixedTimestampPrecision(base, 0, base.getArgumentCount())) {
            return true;
        }
        final FunctionFactoryDescriptor overload = base.getOverload();
        final int sigArgCount = overload.getSigArgCount();
        for (int a = 0, m = base.getArgumentCount(); a < m; a++) {
            final BoundExpression arg = base.argumentAt(a);
            final int argType = arg.getDataType();
            if (ColumnType.isUndefinedArray(argType)) {
                return true;
            }
            if (a < sigArgCount && !FunctionFactoryDescriptor.isArray(overload.getArgTypeWithFlags(a))) {
                final short declaredTag = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(a));
                if (declaredTag == ColumnType.VAR_ARG) {
                    if (!BatchFallibility.convertsWithoutFailure(argType)
                            && ((arg.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                            || !Fallibility.isArgumentInfallible(base, a))) {
                        return true;
                    }
                } else if (canConvertToTypeFail(arg, declaredTag)) {
                    return true;
                }
            } else if (!BatchFallibility.convertsWithoutFailure(argType)) {
                return true;
            }
        }
        for (int a = 0, m = fn.getArgumentCount(); a < m; a++) {
            if (BatchFallibility.canFail(child, fn.argumentAt(a))) {
                return true;
            }
        }
        return false;
    }

    private static boolean canConvertToTypeFail(BoundExpression arg, int target) {
        if (target == ColumnType.UNDEFINED) {
            return false;
        }
        final int source = arg.getDataType();
        if (source == target || source == ColumnType.NULL) {
            return false;
        }
        if (target == ColumnType.DECIMAL && ColumnType.isDecimal(source)) {
            return false;
        }
        if (ColumnType.isVarcharOrString(target) && ColumnType.isSymbolOrStringOrVarchar(source)) {
            return false;
        }
        if (ColumnType.isUndefinedArray(source)) {
            return true;
        }
        if (ColumnType.isDecimal(target) && target != ColumnType.DECIMAL) {
            return NullValue.ofArgument(arg, NullValue.NOT_NULL, target) == NullValue.MAY_FAIL;
        }
        if (BatchFallibility.convertsWithoutFailure(source)) {
            return false;
        }
        // Microsecond TIMESTAMP and DATE widen without overflow to non-nanosecond primitive targets (e.g. LONG, DOUBLE).
        if ((ColumnType.isTimestampMicro(source) || source == ColumnType.DATE)
                && FixedBits.isPrimitive(target) && !ColumnType.isTimestampNano(target)) {
            return false;
        }
        if ((arg.getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
            if (ColumnType.isTimestampNano(target)
                    && (Fallibility.isCoarseTime(source) || ColumnType.isSymbolOrStringOrVarchar(source))) {
                return true;
            }
            if (ColumnType.isSymbol(source) && (target == ColumnType.DATE || target == ColumnType.FLOAT)) {
                return true;
            }
            return NullValue.ofArgument(arg, NullValue.NOT_NULL, target) == NullValue.MAY_FAIL;
        }
        return true;
    }

    private static boolean canSampleByFail(SampleByPlan sample, @Nullable TimeStepPlanner timeSteps) {
        // Streaming FILL or explicit grid clauses can fail on NULL/underflowing/out-of-order timestamps or open-time bounds.
        if (!sample.isFillNone()
                || sample.getFrom() != null
                || sample.getTo() != null
                || sample.getOffset() != null
                || sample.getTimezone() != null) {
            return true;
        }
        final LogicalPlan child = sample.getChild();
        if (canCountInputFail(child, timeSteps)
                || (sample.getBucket() != null && BatchFallibility.canFail(child, sample.getBucket()))) {
            return true;
        }
        final ObjList<BoundExpression> groupExprs = sample.getGroupingExpressions();
        for (int i = 0, n = groupExprs.size(); i < n; i++) {
            if (BatchFallibility.canFail(child, groupExprs.getQuick(i))) {
                return true;
            }
        }
        final ObjList<FunctionExpression> aggs = sample.getAggregates();
        for (int i = 0, n = aggs.size(); i < n; i++) {
            if (canAggregateCallFail(aggs.getQuick(i), child)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isFallibleGridBound(LogicalPlan child, @Nullable BoundExpression bound) {
        return bound != null && (!(bound instanceof ConstantExpression) || BatchFallibility.canFail(child, bound));
    }

    private static boolean canHorizonJoinFail(HorizonJoinPlan horizon, @Nullable TimeStepPlanner timeSteps) {
        if (canCountInputFail(horizon.getMaster(), timeSteps)) {
            return true;
        }
        final OutputSchema masterOut = horizon.getMaster().getOutput();
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            if (canCountInputFail(slave.getInput(), timeSteps)
                    || (slave.getKeyCheck() != null && BatchFallibility.canFail(horizon, slave.getKeyCheck()))
                    || TimeStepPlanner.canKeysCastFail(masterOut, slave.getInput().getOutput(), slave.getKeys())) {
                return true;
            }
        }
        return false;
    }

    private static boolean canWindowFail(WindowPlan window, @Nullable TimeStepPlanner timeSteps) {
        final LogicalPlan child = window.getChild();
        if (canCountInputFail(child, timeSteps)) {
            return true;
        }
        final ObjList<WindowSpec> specs = window.getSpecs();
        for (int i = 0, n = specs.size(); i < n; i++) {
            final WindowSpec spec = specs.getQuick(i);
            final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
            for (int j = 0, m = partitionBy.size(); j < m; j++) {
                if (BatchFallibility.canFail(child, partitionBy.getQuick(j))) {
                    return true;
                }
            }
            if (spec.getAnchor() != null && BatchFallibility.canFail(child, spec.getAnchor())) {
                return true;
            }
        }
        final ObjList<FunctionExpression> functions = window.getFunctions();
        for (int i = 0, n = functions.size(); i < n; i++) {
            final FunctionExpression fn = functions.getQuick(i);
            if (fn.isAggregate() ? canAggregateCallFail(fn, child) : canWindowCallFail(fn, child)) {
                return true;
            }
        }
        return false;
    }

    private static boolean canWindowCallFail(FunctionExpression fn, LogicalPlan child) {
        final WindowLowering.Family family = fn.getOverload().getWindowLowering();
        if (family == null) {
            return true;
        }
        switch (family) {
            case PERCENTILE_CONT, PERCENTILE_DISC, MULTI_PERCENTILE_CONT, MULTI_PERCENTILE_DISC,
                 CADENCE, LTTB, M4, MINMAX, SDT, UNIFORM -> {
                return true;
            }
            case SUM, AVG -> {
                if (BatchWindowCompiler.isDecimal(fn)) {
                    return true;
                }
            }
            case NTILE -> {
                if (fn.getArgumentCount() > 0 && !(fn.argumentAt(0) instanceof ConstantExpression)) {
                    return true;
                }
            }
            case LAG, LEAD, NTH_VALUE -> {
                if (fn.getArgumentCount() > 1 && !(fn.argumentAt(1) instanceof ConstantExpression)) {
                    return true;
                }
            }
            case EMA, VWEMA -> {
                if (fn.getArgumentCount() < 3
                        || !(fn.argumentAt(1) instanceof ConstantExpression)
                        || !(fn.argumentAt(2) instanceof ConstantExpression)) {
                    return true;
                }
            }
            default -> {
            }
        }
        for (int i = 0; i < 2; i++) {
            final int pos = BatchWindowCompiler.argumentPosition(fn, i);
            if (pos >= fn.getArgumentCount()) {
                break;
            }
            final int target = BatchWindowCompiler.argumentType(fn, i);
            if (target != ColumnType.UNDEFINED && canConvertToTypeFail(fn.argumentAt(pos), target)) {
                return true;
            }
        }
        if ((family == WindowLowering.Family.LAG || family == WindowLowering.Family.LEAD)
                && fn.getArgumentCount() > 2
                && canConvertToTypeFail(fn.argumentAt(2), fn.getDataType())) {
            return true;
        }
        for (int a = 0, m = fn.getArgumentCount(); a < m; a++) {
            if (BatchFallibility.canFail(child, fn.argumentAt(a))) {
                return true;
            }
        }
        return false;
    }

    private static boolean canWindowJoinFail(WindowJoinPlan wj, @Nullable TimeStepPlanner timeSteps) {
        if (canCountInputFail(wj.getMaster(), timeSteps)) {
            return true;
        }
        final ObjList<WindowJoinStep> steps = wj.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final WindowJoinStep step = steps.getQuick(i);
            final LogicalPlan slave = step.getSlave();
            final BoundExpression filter = step.isKeyPlanned() ? step.getResidualFilter() : step.getFilter();
            if (canCountInputFail(slave, timeSteps)
                    || (filter != null && BatchFallibility.canFail(wj, filter))
                    || isFallibleGridBound(wj, step.getLoExpression())
                    || isFallibleGridBound(wj, step.getHiExpression())
                    || (step.isKeyPlanned() && canWindowJoinKeyCastFail(step.getMasterScope(), slave.getOutput(), step))) {
                return true;
            }
            final ObjList<FunctionExpression> aggs = step.getAggregates();
            for (int j = 0, m = aggs.size(); j < m; j++) {
                if (canAggregateCallFail(aggs.getQuick(j), wj)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean canWindowJoinKeyCastFail(OutputSchema masterOut, OutputSchema slaveOut, WindowJoinStep step) {
        final IntList masterKeys = step.getMasterKeyColumnIds();
        final IntList slaveKeys = step.getSlaveKeyColumnIds();
        final int n = masterKeys.size();
        if (n != slaveKeys.size()) {
            return true;
        }
        for (int i = 0; i < n; i++) {
            final int mIdx = masterOut.getColumnIndexById(masterKeys.getQuick(i));
            final int sIdx = slaveOut.getColumnIndexById(slaveKeys.getQuick(i));
            if (mIdx < 0 || sIdx < 0 || masterOut.getColumnType(mIdx) != slaveOut.getColumnType(sIdx)) {
                return true;
            }
        }
        return false;
    }

    private RecordMetadata lowerInRounds(RoundsSpec spec, LogicalPlan stage, @Nullable Handle<DriverSegment> segmentHandle,
                                         ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final int start = operators.size();
        spec.addInput(operators, state.scope());
        final PhysicalRounds rounds = new PhysicalRounds(spec, segmentHandle);
        operators.add(rounds);
        final RecordMetadata outMeta = spec.addOutput(operators, state.scope());
        PhysicalOperator.joinLast(operators, start);
        operators.getLast().show(explainer.explainInRounds(stage, 1));
        return outMeta;
    }

    private PlanRows finishDriven(Subplan serial, int base, int drivenTop, @Nullable SampleByPlan sampled, boolean allowFanOut) throws SqlException {
        final int drivers = allowFanOut ? state.parallelism().getDrivers() : 1;
        final DriverRows rows = DriverRows.of(this, serial, state.chain.getQuick(drivenTop).inputAt(0), drivers);
        if (sampled == null) {
            return driven(rows, base, drivenTop);
        }
        try {
            rows.addBucketGroups(sampled);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        return sampled(rows, sampled, base, drivenTop - 1);
    }

    /**
     * Whether {@code stage} feeds the deferred query result directly (across non-sorting LIMITs or split serial filters).
     */
    boolean feedsResult(LogicalPlan stage) {
        return feedsResult(stage, true);
    }

    /**
     * Whether {@code stage} feeds the query result directly without passing through a LIMIT whose tail copies rows
     * via {@code BatchCopier} (negative or non-constant bounds).
     */
    boolean feedsResultDirect(LogicalPlan stage) {
        return feedsResult(stage, false);
    }

    private boolean feedsResult(LogicalPlan stage, boolean allowsTailCopy) {
        LogicalPlan plan = state.deferredResultStage;
        while (plan != stage && plan instanceof LimitPlan limit && !isSortLimit(limit)
                && (allowsTailCopy || isForwardOnlyLimit(limit))) {
            plan = limit.getChild();
        }
        return plan == stage || plan != null && state.serialFilters.get(plan) == stage;
    }

    /**
     * Has the drivers of {@code rows} evaluate the conjuncts of {@code filter} that drivers can, and returns the filter by
     * the others, which one driver evaluates: {@code filter} itself where the first conjunct needs that.
     */
    private FilterPlan serialFilter(DriverRows rows, FilterPlan filter) throws SqlException {
        final PlanRules.SplitPredicate split = PlanRules.split(filter.getPredicate(), true, expressionRewriter);
        assert split.serial() != null : "drivers can run the whole filter";
        if (split.parallel() == null) {
            return filter;
        }
        rows.addFilter(split.parallel());
        final FilterPlan rest = new FilterPlan().of(filter.getChild(), split.serial(), filter.getPosition());
        state.serialFilters.put(filter, rest);
        return rest;
    }

    Subplan deferredInput(LogicalPlan plan) throws SqlException {
        final ObjList<LogicalPlan> stages = new ObjList<>();
        LogicalPlan leaf = plan;
        boolean hasComputedProjection = false;
        ProjectPlan resultProjection = null;
        while (!sharedResults.isShared(leaf)) {
            if (leaf instanceof ProjectPlan project) {
                hasComputedProjection |= LogicalPlans.isComputedProjection(project);
                if (resultProjection == null) {
                    resultProjection = project;
                }
            } else if (!(leaf instanceof LimitPlan limit) || isSortLimit(limit)) {
                break;
            }
            stages.add(leaf);
            leaf = leaf.inputAt(0);
        }
        final boolean deferStage = leaf instanceof SetOperationPlan || leaf instanceof FilterPlan;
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
                input = attachLevel4RuntimeFilters(input, project);
            } else {
                final LimitPlan limit = (LimitPlan) stage;
                final ObjList<PhysicalOperator<?>> operators = new ObjList<>(1);
                try {
                    operators.add(lowering.limit(limit, null, input.metadata(), operators));
                    operators.getQuick(0).show(explainer.explain(limit));
                    attachLevel4RuntimeFilters(operators, input.metadata(), limit);
                    input = new Subplan(PhysicalPipeline.of(input.pipeline(), operators), input.metadata());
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
        final ObjList<PhysicalOperator<?>> operators = new ObjList<>(1);
        try {
            final ObjList<LogicalPlan> steps = new ObjList<>(1);
            steps.add(project);
            final boolean waitsForWal = hasWalWait(project);
            final PhysicalLazyProjection projection = new PhysicalLazyProjection(steps, base.metadata(), memoize, waitsForWal,
                    waitsForWal, !waitsForWal, null);
            operators.add(projection);
            projection.show(explainer.explain(project));
            return new Subplan(PhysicalPipeline.of(base.pipeline(), operators), projection.getMetadata());
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            Misc.free(base.pipeline(), th);
            throw th;
        }
    }

    /**
     * The rows of the plan as one pipeline.
     */
    Subplan subplan(LogicalPlan plan) throws SqlException {
        return rows(plan).serial();
    }

    /**
     * The rows of {@code plan}, an input that the first step of a join drives by: the demand of the consumer of the join
     * reaches them through its steps, see {@link BatchSegmentPlanner#isConsumerDemanded}. {@code isInDrivers}: the drivers
     * of the plan run the step.
     */
    PlanRows drivingRows(LogicalPlan plan, boolean isInDrivers) throws SqlException {
        return rows(plan, state.demandBase, isInDrivers);
    }

    /**
     * The rows of {@code plan}, whose consumer passes no demand on to them.
     */
    PlanRows rows(LogicalPlan plan) throws SqlException {
        return rows(plan, state.chain.size(), false);
    }

    /**
     * As {@link #rows}, for the drivers of a join, which run the filters and projections over a serial stage too.
     */
    PlanRows rowsInDrivers(LogicalPlan plan) throws SqlException {
        return rows(plan, state.chain.size(), true);
    }

    /**
     * The rows of the chain of single-input nodes from the plan down to the node that starts it, over the rows of that
     * node. {@code demandBase}: the first plan of the generator's chain that the demand of the rows' consumer passes.
     * {@code isInDrivers}: the consumer is a join that the drivers of the plan run.
     */
    private PlanRows rows(LogicalPlan plan, int demandBase, boolean isInDrivers) throws SqlException {
        final int base = state.chain.size();
        LogicalPlan leaf = plan;
        while (leaf instanceof UnaryPlan stage && !sharedResults.isShared(stage) && !isEmptiedFilter(stage)) {
            state.chain.add(stage);
            leaf = stage.getChild();
        }
        final int enclosingBase = state.chainBase;
        final int enclosingDemandBase = state.demandBase;
        final boolean isEnclosingInDrivers = state.isReadInDrivers;
        state.chainBase = base;
        state.demandBase = demandBase;
        state.isReadInDrivers = isInDrivers;
        try {
            final int producer = sharedResults.sharedProducer(leaf);
            if (producer >= 0) {
                return sharedResults.producerRows(producer, base);
            }
            final int read = sharedResults.sharedRead(leaf);
            if (read >= 0) {
                return sharedResults.sharedReadRows(read, base);
            }
            return switch (leaf) {
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB && scan.isUpdate() ->
                        segments.updateStubRows(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.UPDATE_STUB ->
                        segments.emptyScanRows(scan, base);
                case ScanPlan scan when scan.getAccessPath() == ScanPlan.AccessPath.POSTING_DISTINCT ->
                        segments.distinctKeysRows(scan, base);
                case ScanPlan scan when isEmpty(scan) -> segments.emptyScanRows(scan, base);
                case ScanPlan scan -> segments.scanRows(scan, base);
                case FunctionSourcePlan source -> segments.functionSourceRows(source, base);
                case FilterPlan filter -> {
                    final Subplan input = emptied(subplan(filter.getChild()), filter.getOutput());
                    yield pipeline(input.pipeline(), input.metadata(), base, state.chain.size() - 1, null, new ObjList<>());
                }
                case SetOperationPlan operation ->
                        sets.setOperationRows(operation, base, operation == state.deferredResultStage);
                case JoinPlan join -> {
                    final int dictMark = segments.pushJoinProbeDictKeys(join);
                    try {
                        yield joins.joinRows(join, base);
                    } finally {
                        segments.popJoinProbeDictKeys(dictMark);
                    }
                }
                case WindowJoinPlan join -> timeSeriesJoins.windowJoinRows(join, base);
                case HorizonJoinPlan horizon -> timeSeriesJoins.horizonRows(horizon, base);
                case GuardedReadPlan guarded -> guardedReadRows(guarded, base);
                case ReadPlan sharedRead ->
                        throw new AssertionError(sharedRead.getClass().getSimpleName() + " has no shared producer");
                case UnaryPlan stage ->
                        throw new AssertionError("unary stage escaped its chain: " + stage.getClass().getSimpleName());
            };
        } finally {
            state.chain.setPos(base);
            state.chainBase = enclosingBase;
            state.demandBase = enclosingDemandBase;
            state.isReadInDrivers = isEnclosingInDrivers;
        }
    }

    /**
     * The rows of the read that the guard of {@code read} chooses in each execution, on the drivers of either read where
     * drivers put those out, and the chain above it.
     */
    private PlanRows guardedReadRows(GuardedReadPlan read, int base) throws SqlException {
        PlanRows filtered = null;
        PlanRows unfiltered = null;
        Subplan filteredSerial = null;
        Subplan unfilteredSerial = null;
        PhysicalGuardedSource source = null;
        ObjList<PhysicalOperator<?>> ops = null;
        DriverRows guardedRows = null;
        try {
            filtered = rows(read.getFiltered());
            unfiltered = rows(read.getOpen());
            final int drivers = Math.max(filtered instanceof DriverRows driven ? driven.getDrivers() : 1,
                    unfiltered instanceof DriverRows driven ? driven.getDrivers() : 1);
            final RecordMetadata metadata = unfiltered.metadata().getTimestampIndex() == -1
                    || filtered.metadata().getTimestampIndex() == unfiltered.metadata().getTimestampIndex()
                    ? unfiltered.metadata() : GenericRecordMetadata.copyOfSansTimestamp(unfiltered.metadata());
            final ExplainNode node = subqueries.withSubqueries(
                    new ExplainNode("Conditional Filter")
                            .predicate("guard", printer.expressionText(read.getGuard()))
                            .output(read.getOutput()),
                    read
            );
            if (drivers == 1) {
                filteredSerial = filtered.serial();
                filtered = null;
                unfilteredSerial = unfiltered.serial();
                unfiltered = null;
                source = new PhysicalGuardedSource(filteredSerial.pipeline(), unfilteredSerial.pipeline(), read.getGuard());
                filteredSerial = unfilteredSerial = null;
                source.show(node);
                ops = new ObjList<>();
                attachLevel4RuntimeFilters(ops, metadata, read);
                final PhysicalGuardedSource ownedSource = source;
                final ObjList<PhysicalOperator<?>> ownedOps = ops;
                source = null;
                ops = null;
                return pipeline(ownedSource, metadata, base, state.chain.size() - 1, null, ownedOps);
            }
            filtered = DriverRows.ofInput(this, filtered, read.getFiltered(), drivers);
            unfiltered = DriverRows.ofInput(this, unfiltered, read.getOpen(), drivers);
            guardedRows = DriverRows.ofGuarded(this, (DriverRows) filtered, (DriverRows) unfiltered, read, metadata, node);
            filtered = unfiltered = null;
            attachLevel4RuntimeFilters(guardedRows, read);
            final DriverRows ownedRows = guardedRows;
            guardedRows = null;
            return driven(ownedRows, base, state.chain.size() - 1);
        } catch (Throwable th) {
            Misc.freeObjList(ops, th);
            Misc.free(source, th);
            Misc.free(guardedRows, th);
            Misc.free(unfilteredSerial, th);
            Misc.free(filteredSerial, th);
            Misc.free(unfiltered, th);
            Misc.free(filtered, th);
            throw th;
        }
    }

    /**
     * Attaches any Level-4 runtime filters targeting {@code plan} onto {@code rows}, skipping shared producers
     * (whose filters attach per reader in {@link #attachLevel4RuntimeFiltersOnReader}).
     */
    void attachLevel4RuntimeFilters(DriverRows rows, LogicalPlan plan) {
        if (state.runtimeFilters == null || sharedResults.isProducer(plan)) {
            return;
        }
        final PhysicalDynamicFilter rf = state.runtimeFilters.buildLevel4Filter(plan, rows.metadata(), !rows.isSerial());
        if (rf != null) {
            rows.getStages().add(rf);
        }
    }

    /**
     * Attaches any Level-4 runtime filters targeting {@code plan} onto a shared-result reader's {@code rows}.
     */
    void attachLevel4RuntimeFiltersOnReader(DriverRows rows, LogicalPlan plan) {
        if (state.runtimeFilters == null) {
            return;
        }
        final PhysicalDynamicFilter rf = state.runtimeFilters.buildLevel4Filter(plan, rows.metadata(), !rows.isSerial());
        if (rf != null) {
            rows.getStages().add(rf);
        }
    }

    /**
     * Attaches any Level-4 runtime filters targeting {@code plan} onto a serial pipeline's {@code operators}.
     */
    void attachLevel4RuntimeFilters(ObjList<PhysicalOperator<?>> operators, RecordMetadata metadata, LogicalPlan plan) {
        if (state.runtimeFilters == null || sharedResults.isProducer(plan)) {
            return;
        }
        final PhysicalDynamicFilter rf = state.runtimeFilters.buildLevel4Filter(plan, metadata, false);
        if (rf != null) {
            operators.add(rf);
        }
    }

    /**
     * Wraps {@code subplan} with any Level-4 runtime filters targeting {@code plan}.
     */
    Subplan attachLevel4RuntimeFilters(Subplan subplan, LogicalPlan plan) {
        if (state.runtimeFilters == null || sharedResults.isProducer(plan)) {
            return subplan;
        }
        final PhysicalDynamicFilter rf = state.runtimeFilters.buildLevel4Filter(plan, subplan.metadata(), false);
        if (rf == null) {
            return subplan;
        }
        try {
            final ObjList<PhysicalOperator<?>> ops = new ObjList<>(1);
            ops.add(rf);
            return new Subplan(PhysicalPipeline.of(subplan.pipeline(), ops), subplan.metadata());
        } catch (Throwable th) {
            Misc.free(rf, th);
            Misc.free(subplan, th);
            throw th;
        }
    }

    /**
     * The rows of {@code input}, which the plan proves empty: none, as legacy's empty factory gives them in place of the
     * factory it proves empty. The empty source owns the generated input and never opens it, and each opening checks the
     * reads of tables the input holds, see {@link PhysicalEmptied}. Takes the input.
     */
    Subplan emptied(Subplan input, OutputSchema output) {
        PhysicalEmptied emptied = null;
        try {
            emptied = new PhysicalEmptied(input.pipeline());
            emptied.show(new ExplainNode("Empty Scan").output(output));
            return new Subplan(PhysicalPipeline.of(emptied, new ObjList<>()), input.metadata());
        } catch (Throwable th) {
            if (emptied != null) {
                Misc.free(emptied, th);
            } else {
                Misc.free(input, th);
            }
            throw th;
        }
    }

    /**
     * The physical node of a filter of rows of {@code metadata}, which the predicate reads all columns of, see
     * {@link #describeFilter(BoundExpression, FilterPlan.Algorithm, OutputSchema, RecordMetadata, RecordMetadata, PhysicalFilter.DriverReads)}.
     */
    PhysicalOperator<?> describeFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata)
            throws SqlException {
        return describeFilter(predicate, algorithm, input, metadata, metadata, PhysicalFilter.DriverReads.NONE);
    }

    public static RecordMetadata leadingMetadata(RecordMetadata rowMetadata, int columnCount) {
        if (rowMetadata.getColumnCount() <= columnCount) {
            return rowMetadata;
        }
        final GenericRecordMetadata leading = new GenericRecordMetadata();
        for (int i = 0; i < columnCount; i++) {
            leading.add(TableColumnMetadata.copyOf(rowMetadata, i, rowMetadata.getColumnName(i)));
        }
        final int tsIndex = rowMetadata.getTimestampIndex();
        if (tsIndex >= 0 && tsIndex < columnCount) {
            leading.setTimestampIndex(tsIndex);
        }
        return leading;
    }

    /**
     * The physical node of a filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the
     * predicate over, see {@link PhysicalFilter}, or of a {@link PhysicalBatchGate gate} where the plan proves, by
     * {@code algorithm}, that the predicate has one value for the execution.
     */
    PhysicalOperator<?> describeFilter(BoundExpression predicate, @Nullable FilterPlan.Algorithm algorithm, OutputSchema input, RecordMetadata metadata,
                                       RecordMetadata rowMetadata, PhysicalFilter.DriverReads driverReads) throws SqlException {
        if (isGate(algorithm)) {
            return new PhysicalBatchGate(new PhysicalGate(predicate), rowMetadata.getColumnCount());
        }
        return PhysicalFilter.of(predicate, input, leadingMetadata(metadata, input.getColumnCount()), rowMetadata, driverReads, state.scope());
    }

    /**
     * Narrow per-partition fused consumer match over a keyed {@link AggregatePlan}:
     * either bounded {@code HashGroups -> Top-N} or {@code HashGroups -> single-layer unkeyed outer agg}.
     */
    private static final class FusedGroupMatch {
        final PhysicalHashGroups groups;
        final boolean isTopN;
        final int nextTop;
        final RecordMetadata outputMetadata;
        final LogicalPlan topPlan;

        private FusedGroupMatch(
                PhysicalHashGroups groups,
                RecordMetadata outputMetadata,
                LogicalPlan topPlan,
                int nextTop,
                boolean isTopN
        ) {
            this.groups = groups;
            this.outputMetadata = outputMetadata;
            this.topPlan = topPlan;
            this.nextTop = nextTop;
            this.isTopN = isTopN;
        }
    }

    /**
     * A plan the generator generated, with the facts of its result: the table an UPDATE writes, or the table whose row
     * ids the result keeps, or null.
     */
    private record GeneratedPlan(PhysicalPlan plan, RecordMetadata metadata, ObjList<String> notes, int scanDirection,
                                 @Nullable TableToken table, boolean hasTableScanTimestamp,
                                 boolean hasNonNullTimestamp) {
    }
}
