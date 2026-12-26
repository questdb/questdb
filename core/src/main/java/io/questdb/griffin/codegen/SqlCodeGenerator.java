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

package io.questdb.griffin.codegen;

import io.questdb.ParanoiaState;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.ExplainPlanFactory;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.ConditionalFilterRecordCursorFactory;
import io.questdb.griffin.engine.table.MasterSuffixRows;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionSymbolCastRecordCursorFactory;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.Objects;

import static io.questdb.griffin.model.QueryModel.CREATE_MAT_VIEW;

/**
 * Generates the executable factory tree of a bound logical plan. Ownership contract: a generate* method
 * either returns a factory its caller owns, or throws having closed everything it created. A generate*
 * method or factory constructor that takes child factories or functions consumes them on entry, including
 * when it throws, so a caller never closes an input it has handed over.
 */
public class SqlCodeGenerator implements Mutable, Closeable {
    private static final int MIN_RETAINED_FRAMES = 32;
    public static boolean ALLOW_FUNCTION_MEMOIZATION = true;
    private final AggregateFactoryGenerator aggregateGenerator;
    private final BytecodeAssembler asm;
    private final CairoConfiguration configuration;
    private final OutputSchema emptySchema;
    private final EntityColumnFilter entityColumnFilter;
    private final FilterFactoryGenerator filterGenerator;
    private final FunctionInstantiator functionInstantiator;
    private final ObjList<GenerationFrame> generationFrames = new ObjList<>();
    // The inputs whose rows a LIMIT over their owner bounds, and their owners, paired by index: the master of an ASOF or
    // LT join, which reads one row of it per row it returns, and each branch of a UNION ALL, which returns every row it
    // reads; see collectRowBoundedJoins(). They hold the factories of the generation under way, and the outermost
    // generate() clears them as it returns or fails, once it marked the joins whose rows are the query's own.
    private final ObjList<RecordCursorFactory> limitBoundedInputOwners = new ObjList<>();
    private final ObjList<RecordCursorFactory> limitBoundedInputs = new ObjList<>();
    private final MemoryCARW jitIRMem;
    private final JoinFactoryGenerator joinGenerator;
    private final LatestByFactoryGenerator latestByGenerator;
    private final ProjectionFactoryGenerator projectionGenerator;
    private final RetainedCapacity retainedFrameCapacity = new RetainedCapacity(MIN_RETAINED_FRAMES);
    private final SampleByFactoryGenerator sampleByGenerator;
    private final ScanFactoryGenerator scanGenerator;
    private final SetOperationFactoryGenerator setOperationGenerator;
    private final SortFactoryGenerator sortGenerator;
    private final WindowFactoryGenerator windowGenerator;
    private int generationDepth;
    private int peakFrameCount;
    private int usedFrameCount;

    public SqlCodeGenerator(
            CairoConfiguration configuration,
            CharacterStore characterStore,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            OutputSchema emptySchema,
            PlanTables planTables,
            BoundExpressionRewriter expressionRewriter,
            FunctionInstantiator functionInstantiator,
            TableFunctionSources functionSources,
            CompilerTemporaries temporaries
    ) {
        try {
            this.configuration = configuration;
            this.asm = asm;
            this.entityColumnFilter = entityColumnFilter;
            this.emptySchema = emptySchema;
            this.functionInstantiator = functionInstantiator;
            final RecordComparatorCompiler recordComparatorCompiler = new RecordComparatorCompiler(asm);
            this.jitIRMem = Vm.getCARWInstance(
                    configuration.getSqlJitIRMemoryPageSize(),
                    configuration.getSqlJitIRMemoryMaxPages(),
                    MemoryTag.NATIVE_SQL_COMPILER
            );
            // Pre-touch JIT IR memory to avoid false positive memory leak detections.
            jitIRMem.putByte((byte) 0);
            jitIRMem.truncate();
            final PageFrameReduceTaskFactory reduceTaskFactory =
                    () -> new PageFrameReduceTask(configuration, MemoryTag.NATIVE_SQL_COMPILER);
            this.filterGenerator = new FilterFactoryGenerator(configuration, characterStore, jitIRMem, reduceTaskFactory,
                    functionInstantiator, expressionRewriter, temporaries.sink, temporaries.indexes, temporaries.values, temporaries.longs);
            this.aggregateGenerator = new AggregateFactoryGenerator(configuration, this, filterGenerator,
                    functionInstantiator, asm, entityColumnFilter, reduceTaskFactory);
            this.joinGenerator = new JoinFactoryGenerator(configuration, this, filterGenerator, functionInstantiator, asm,
                    entityColumnFilter, reduceTaskFactory, expressionRewriter, temporaries.sink, temporaries.ids, temporaries.indexes);
            this.latestByGenerator = new LatestByFactoryGenerator(configuration, this, asm, temporaries.longs);
            this.projectionGenerator = new ProjectionFactoryGenerator(functionInstantiator, characterStore);
            this.scanGenerator = new ScanFactoryGenerator(configuration, filterGenerator, latestByGenerator, functionInstantiator,
                    expressionRewriter, functionSources, reduceTaskFactory, planTables);
            this.sortGenerator = new SortFactoryGenerator(configuration, this, filterGenerator, projectionGenerator, asm, entityColumnFilter,
                    recordComparatorCompiler);
            this.sampleByGenerator = new SampleByFactoryGenerator(configuration, this, functionInstantiator, asm,
                    entityColumnFilter, sortGenerator, aggregateGenerator);
            this.setOperationGenerator = new SetOperationFactoryGenerator(configuration, this, sortGenerator, asm, entityColumnFilter);
            this.windowGenerator = new WindowFactoryGenerator(configuration, this, functionInstantiator, asm, entityColumnFilter,
                    recordComparatorCompiler, characterStore);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Wraps a union factory in the projection that re-symbolises the given STRING columns. Takes
     * ownership of {@code union}, including on failure.
     */
    @TestOnly
    public static RecordCursorFactory resymboliseUnion(RecordCursorFactory union, IntList symbolColumns) {
        return SetOperationFactoryGenerator.maybeResymboliseUnion(union, symbolColumns);
    }

    @Override
    public void clear() {
        final Throwable failure = resetBestEffort(null);
        final int retainedFrameCount = retainedFrameCapacity.endUse(peakFrameCount);
        peakFrameCount = 0;
        if (generationFrames.size() > retainedFrameCount) {
            generationFrames.remove(retainedFrameCount, generationFrames.size() - 1);
        }
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            generationFrames.getQuick(i).trimRetainedCapacity();
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, generationFrames);
        generationFrames.clear();
        generationDepth = 0;
        peakFrameCount = 0;
        usedFrameCount = 0;
        failure = Misc.freeBestEffort(failure, jitIRMem);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Resets active generation frames without ending the statement's retention window.
     */
    public void reset() {
        CairoException.rethrowCleanupFailure(resetBestEffort(null));
    }

    /**
     * Resets active generation frames without ending the statement's retention window, so that they no longer refer
     * to the factories generation handed over. Returns the cleanup failure folded into {@code failure}.
     */
    public Throwable resetBestEffort(Throwable failure) {
        for (int i = 0, n = usedFrameCount; i < n; i++) {
            failure = Misc.clearBestEffort(failure, generationFrames.getQuick(i));
        }
        peakFrameCount = Math.max(peakFrameCount, usedFrameCount);
        generationDepth = 0;
        usedFrameCount = 0;
        limitBoundedInputOwners.clear();
        limitBoundedInputs.clear();
        failure = Misc.clearBestEffort(failure, joinGenerator);
        failure = Misc.clearBestEffort(failure, filterGenerator);
        return failure;
    }

    public RecordCursorFactory generate(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException {
        if (root == null) {
            throw new IllegalStateException("query is not bound");
        }
        if (generationFrames.size() == generationDepth) {
            generationFrames.add(new GenerationFrame(configuration));
        }
        final GenerationFrame frame = generationFrames.getQuick(generationDepth++);
        usedFrameCount = Math.max(usedFrameCount, generationDepth);
        final int sharedBoundMark = functionInstantiator.getSharedBoundMark();
        boolean isFrozen = false;
        try {
            if (!root.isPhysicalFrozen()) {
                root.freezePhysicalProperties();
                isFrozen = true;
            }
            frame.clear();
            projectionGenerator.setReferenceCounts(frame, root.getOutput(), 1);
            projectionGenerator.collectColumnReferenceCounts(frame, root);
            final RecordCursorFactory factory = frame.claimedTree(generate(frame, root, executionContext));
            if (generationDepth == 1) {
                markClientRowSource(factory);
            }
            return factory;
        } catch (Throwable th) {
            Misc.free(frame, th);
            throw th;
        } finally {
            try {
                functionInstantiator.releaseSharedBounds(sharedBoundMark);
                if (isFrozen) {
                    root.unfreezePhysicalProperties();
                }
            } finally {
                if (--generationDepth == 0) {
                    limitBoundedInputOwners.clear();
                    limitBoundedInputs.clear();
                }
            }
        }
    }

    /**
     * Generates set-operation cast functions directly for parity testing against {@link io.questdb.griffin.plan.logical.SetOperationCasts#validateCast}.
     */
    @TestOnly
    public static ObjList<Function> generateSetOperationCastFunctions(
            SqlExecutionContext executionContext,
            RecordMetadata castToMetadata,
            RecordMetadata castFromMetadata
    ) throws SqlException {
        return SetOperationFactoryGenerator.generateCastFunctionsForTest(executionContext, castToMetadata, castFromMetadata);
    }

    /**
     * The metadata of a factory that outputs the columns of the output schema and designates its timestamp. It names
     * the columns as {@link #selectPaired} does, without the quotes that protect an alias, see
     * {@link SqlUtil#toColumnName}.
     */
    public static GenericRecordMetadata outputMetadata(OutputSchema output) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            metadata.add(new TableColumnMetadata(SqlUtil.toColumnName(output.getColumnName(i)), output.getColumnType(i),
                    IndexType.NONE, 0, output.isSymbolTableStatic(i), null));
        }
        metadata.setTimestampIndex(output.getTimestampIndex());
        return metadata;
    }

    /**
     * Consumes the generated query factory, or null for a statement without a query.
     */
    public RecordCursorFactory generateExplain(ExecutionModel model, @Nullable RecordCursorFactory factory, int format) {
        RecordCursorFactory owned = factory;
        try {
            if (model.getModelType() != ExecutionModel.QUERY) {
                owned = new RecordCursorFactoryStub(model, factory);
            }
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        return new ExplainPlanFactory(owned, format);
    }

    /**
     * The generation depth the next {@link #generate} call builds its plan at: 0 outside generation, one more for each
     * plan generating around it.
     */
    public int getGenerationDepth() {
        return generationDepth;
    }

    @TestOnly
    public int getGenerationFrameCount() {
        return generationFrames.size();
    }

    @TestOnly
    public int getLimitBoundedInputCount() {
        return limitBoundedInputs.size();
    }

    @TestOnly
    public int getMaxFrameColumnRefCountCapacity() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getColumnRefCountCapacity());
        }
        return max;
    }

    @TestOnly
    public int getMaxFrameProjectionPlanCapacity() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getProjectionPlanCapacity());
        }
        return max;
    }

    @TestOnly
    public int getMaxFrameProjectionRefCountCapacity() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getProjectionRefCountCapacity());
        }
        return max;
    }

    @TestOnly
    public int getMaxFrameSchemaCapacity() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getSchemaCapacity());
        }
        return max;
    }

    @TestOnly
    public int getMaxFrameSlotColumnCapacity() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getSlotColumnCapacity());
        }
        return max;
    }

    @TestOnly
    public int getMaxFrameSlotColumnCount() {
        int max = 0;
        for (int i = 0, n = generationFrames.size(); i < n; i++) {
            max = Math.max(max, generationFrames.getQuick(i).getSlotColumnCount());
        }
        return max;
    }

    @TestOnly
    public boolean hasFramesInUse() {
        return usedFrameCount > 0;
    }

    public void setEnableJitNullChecks(boolean value) {
        filterGenerator.setEnableJitNullChecks(value);
    }

    /**
     * Whether the planned property agrees with the factory's: a property operator planning leaves unknown agrees with
     * none.
     */
    private static boolean isAgreed(PhysicalProperties.Capability derived, boolean actual) {
        return derived != PhysicalProperties.Capability.UNKNOWN && (derived == PhysicalProperties.Capability.YES) == actual;
    }

    /**
     * Whether the plan derives that rewinding the factory computes its rows again, see
     * {@link PhysicalProperties#rewindRecomputes}, exactly where the factory does, so the planner copies the rows a
     * consumer reads again.
     */
    private static boolean isRecomputationDerived(PhysicalProperties.Capability derived, boolean isRecomputing) {
        return isAgreed(derived, isRecomputing);
    }

    private static String physicalPropertyMismatch(LogicalPlan plan, RecordCursorFactory factory) {
        if (!isAgreed(PhysicalProperties.supportsRandomAccess(plan), factory.recordCursorSupportsRandomAccess())) {
            return "derived random access differs from the factory's";
        }
        if (!isAgreed(PhysicalProperties.supportsPageFrameCursor(plan), factory.supportsPageFrameCursor())) {
            return "derived page-frame support differs from the factory's";
        }
        if (!isAgreed(PhysicalProperties.implementsLimit(plan), factory.implementsLimit())) {
            return "derived LIMIT implementation differs from the factory's";
        }
        if (!isAgreed(PhysicalProperties.followsOrderAdvice(plan), factory.followedOrderByAdvice())) {
            return "derived order advice differs from the factory's";
        }
        if (!isRecomputationDerived(PhysicalProperties.rewindRecomputes(plan), factory.isRewindRecomputing())) {
            return "factory recomputes its rows on rewind where the plan derives no recomputation";
        }
        if (PhysicalProperties.scanDirection(plan) != PhysicalProperties.ScanDirection.of(factory.getScanDirection())) {
            return "derived scan direction differs from the factory's";
        }
        if (PhysicalProperties.timestampIndex(plan) != factory.getMetadata().getTimestampIndex()) {
            return "derived designated timestamp differs from the factory's";
        }
        for (int i = 0, n = factory.getMetadata().getColumnCount(); i < n; i++) {
            if (!isAgreed(PhysicalProperties.supportsLongTopK(plan, i), factory.recordCursorSupportsLongTopK(i))) {
                return "derived long top-K support differs from the factory's";
            }
            if (ColumnType.isSymbol(factory.getMetadata().getColumnType(i))
                    && plan.getOutput().isSymbolTableStatic(i) != factory.getMetadata().isSymbolTableStatic(i)) {
                return "derived static symbol table differs from the factory's";
            }
        }
        if (!isAgreed(PhysicalProperties.supportsTimeFrameCursor(plan), factory.supportsTimeFrameCursor())) {
            return "derived time-frame support differs from the factory's";
        }
        if (!isAgreed(PhysicalProperties.supportsSharedCursors(plan), factory.supportsSharedCursors())) {
            return "derived shared-cursor support differs from the factory's";
        }
        if (!Objects.equals(PhysicalProperties.tableToken(plan), factory.getTableToken())) {
            return "derived table token differs from the factory's";
        }
        return null;
    }

    /**
     * Selects from {@code base}, the factory of a plan with output {@code baseOutput}, the column of that output each
     * column of {@code output} pairs in {@code baseIds}, under the names of {@code output}. Consumes {@code base},
     * including on failure.
     */
    private static RecordCursorFactory selectPaired(RecordCursorFactory base, OutputSchema baseOutput, OutputSchema output, IntList baseIds) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final IntList mapping = new IntList(output.getColumnCount());
        try {
            final RecordMetadata baseMetadata = base.getMetadata();
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                final int index = baseOutput.getColumnIndexById(baseIds.getQuick(i));
                if (index < 0 || baseMetadata.getColumnType(index) != output.getColumnType(i)) {
                    throw new IllegalStateException("shared factory differs from the plan its consumer reads");
                }
                mapping.add(index);
                metadata.add(TableColumnMetadata.copyOf(baseMetadata, index, SqlUtil.toColumnName(output.getColumnName(i))));
            }
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return CodegenSupport.select(metadata, mapping, base, false);
    }

    /**
     * Asserts that every physical property the plan derives agrees with the factory codegen built for it, including the
     * empty factory codegen builds where the plan records an empty result: an empty access path, a filter it folds to
     * false and an empty window join. A scan builds it exactly where its access path is empty. The factory of an
     * operator whose consumer reads a copy of its rows, see {@link LogicalPlan#getOutputCopy()}, shows the properties
     * of the plan once copied, {@code isCopy}; before, the check reads its random access, which the copy hides from
     * every reader but the planner, while the copy keeps the order and the designated timestamp, and the check of the
     * copy covers them.
     */
    private static RecordCursorFactory verifyPhysicalProperties(LogicalPlan plan, RecordCursorFactory factory, boolean isCopy) {
        final ScanPlan scan = plan instanceof LatestByPlan latest ? PlanToFactoryRules.latestByScan(latest) : LogicalPlans.scanThroughFilter(plan);
        final String mismatch;
        try {
            if (isCopy) {
                mismatch = physicalPropertyMismatch(plan, factory);
            } else if (scan != null && scan.getAccessPath() == ScanPlan.AccessPath.EMPTY && !factory.isEmpty()) {
                mismatch = "empty access path differs from the factory";
            } else if (plan.getOutputCopy() != null) {
                mismatch = !isAgreed(PhysicalProperties.supportsRandomAccessWithoutCopy(plan), factory.recordCursorSupportsRandomAccess())
                        ? "derived random access of the copied operator differs from the factory's"
                        : !isRecomputationDerived(PhysicalProperties.rewindRecomputesWithoutCopy(plan), factory.isRewindRecomputing())
                          ? "copied operator recomputes its rows on rewind where the plan derives no recomputation" : null;
            } else {
                mismatch = physicalPropertyMismatch(plan, factory);
            }
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        if (mismatch != null) {
            final AssertionError failure = new AssertionError(mismatch);
            Misc.free(factory, failure);
            throw failure;
        }
        return factory;
    }

    /**
     * Checks the factory of the plan's own operator against the plan under {@link ParanoiaState#PLAN_PARANOIA_MODE},
     * see {@link #verifyPhysicalProperties}. Consumes the factory on failure.
     */
    private static RecordCursorFactory verifiedOperator(LogicalPlan plan, RecordCursorFactory factory) {
        return ParanoiaState.PLAN_PARANOIA_MODE ? verifyPhysicalProperties(plan, factory, false) : factory;
    }

    /**
     * Puts the copy of the rows the consumer of the plan reads, see {@link LogicalPlan#getOutputCopy()}, over the
     * factory of the plan's own operator, and checks it against the plan. Consumes the factory on entry, including on
     * failure.
     */
    private RecordCursorFactory copyRows(LogicalPlan plan, RecordCursorFactory factory) {
        final RowCopy copy = plan.getOutputCopy();
        if (copy == null) {
            return factory;
        }
        final RecordCursorFactory copied = RowCopies.copy(configuration, asm, entityColumnFilter, factory, copy);
        return ParanoiaState.PLAN_PARANOIA_MODE ? verifyPhysicalProperties(plan, copied, true) : copied;
    }

    /**
     * Reads the rows of the read's producer through the columns the read pairs: through a shared cursor of the factory
     * the frame holds for the producer, which the read builds when the generator has not reached the producer yet, or
     * from a factory it builds for the producer's plan again, see {@link ReadPlan.Algorithm}.
     */
    private RecordCursorFactory generateDomainRead(GenerationFrame frame, DomainReadPlan read, SqlExecutionContext executionContext) throws SqlException {
        final AggregatePlan producer = read.getProducer();
        final RecordCursorFactory base;
        if (read.getAlgorithm() == ReadPlan.Algorithm.REGENERATED) {
            base = generateOperator(frame, producer, executionContext);
        } else {
            int entry = frame.sharedEntry(producer);
            if (entry < 0) {
                final RecordCursorFactory primary = generateOperator(frame, producer, executionContext);
                try {
                    entry = frame.addPendingProducer(producer, primary);
                } catch (Throwable th) {
                    Misc.free(primary, th);
                    throw th;
                }
            }
            base = frame.shareCursor(entry);
        }
        return selectPaired(base, producer.getOutput(), read.getOutput(), read.getTargetColumnIds());
    }

    private RecordCursorFactory generateGuardedRead(GenerationFrame frame, GuardedReadPlan read, SqlExecutionContext executionContext) throws SqlException {
        RecordCursorFactory filtered = null;
        RecordCursorFactory open = null;
        Function guard = null;
        try {
            filtered = generate(frame, read.getFiltered(), executionContext);
            open = generate(frame, read.getOpen(), executionContext);
            guard = functionInstantiator.instantiate(read.getGuard(), emptySchema, executionContext);
            return new ConditionalFilterRecordCursorFactory(filtered, open, guard);
        } catch (Throwable th) {
            Misc.free(guard, th);
            Misc.free(open, th);
            Misc.free(filtered, th);
            throw th;
        }
    }

    /**
     * Builds the factory of a decorrelation domain other consumers read, which the frame records for its reads, or
     * takes the one a read built before the generator reached the domain.
     */
    private RecordCursorFactory generateProducer(GenerationFrame frame, AggregatePlan producer, SqlExecutionContext executionContext) throws SqlException {
        final int entry = frame.sharedEntry(producer);
        if (entry > -1) {
            return frame.claimProducer(entry);
        }
        final RecordCursorFactory factory = generateOperator(frame, producer, executionContext);
        try {
            frame.placeProducer(producer, factory);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        return factory;
    }

    /**
     * Reads the rows of the read's source through the columns the read pairs: through a shared cursor of the factory
     * the frame holds for the source, which the generator built before the read, or from a factory it builds for the
     * source's plan again, see {@link ReadPlan.Algorithm}. That build reads the head of the source's set operations
     * through a shared cursor of the factory the frame holds for the head where operator planning records one, see
     * {@link SourceReadPlan#getSharedHead()}. A read of a source the generator freed as part of a factory whose rows it
     * proves empty reads no rows, see {@link GenerationFrame#isFreed(int)}.
     */
    private RecordCursorFactory generateSourceRead(GenerationFrame frame, SourceReadPlan read, SqlExecutionContext executionContext) throws SqlException {
        final LogicalPlan source = read.getSource().getInput();
        final RecordCursorFactory base;
        if (read.getAlgorithm() == ReadPlan.Algorithm.REGENERATED) {
            assert read.getSharedHead() == null || frame.sharedEntry(read.getSharedHead()) >= 0 : "source read builds its source again before its head";
            base = generate(frame, source, executionContext);
        } else {
            final int entry = frame.sharedEntry(source);
            if (entry < 0) {
                throw new IllegalStateException("source read precedes its source");
            }
            if (frame.isFreed(entry)) {
                return new EmptyTableRecordCursorFactory(outputMetadata(read.getOutput()));
            }
            base = frame.shareSourceCursor(entry, read.getSource().getBindingAlias());
        }
        return selectPaired(base, source.getOutput(), read.getOutput(), read.getTargetColumnIds());
    }

    private RecordCursorFactory generateUnary(GenerationFrame frame, LogicalPlan plan, SqlExecutionContext executionContext) throws SqlException {
        final LogicalPlan input = plan.inputAt(0);
        final BoundExpression residual = plan instanceof FilterPlan filter ? filter.getPredicate() : null;
        final int placementLo = frame.placementMark();
        final RecordCursorFactory base;
        switch (plan) {
            case FilterPlan filter
                    when residual != null && PlanToFactoryRules.fusedScan(filter) instanceof ScanPlan scan -> {
                return scanGenerator.generateFiltered(frame, scan, residual, null, executionContext);
            }
            case FilterPlan filter when filter.getAlgorithm() == FilterPlan.Algorithm.WINDOW_KEEP_FLAG -> {
                final WindowPlan window = PlanToFactoryRules.generatedWindow(input);
                return windowGenerator.generateWindow(frame, window,
                        input instanceof ProjectPlan project ? project : null, true, executionContext);
            }
            case LimitPlan limit when limit.getApplication() == LimitPlan.Application.MASTER_SUFFIX -> {
                return generateMasterSuffixLimit(frame, limit, input, executionContext);
            }
            case LimitPlan limit when input instanceof DistinctPlan distinct ->
                    base = copyRows(distinct, verifiedOperator(distinct, aggregateGenerator.generateDistinct(frame, distinct, limit, executionContext)));
            default -> base = generate(frame, input, executionContext);
        }
        switch (plan) {
            case FilterPlan filter -> {
                final Function predicate;
                try {
                    predicate = functionInstantiator.instantiate(residual, input.getOutput(), base.getMetadata(), executionContext);
                } catch (Throwable th) {
                    Misc.free(base, th);
                    throw th;
                }
                if (input instanceof FunctionSourcePlan source) {
                    try {
                        scanGenerator.configurePushdown(source, base, residual, executionContext);
                    } catch (Throwable th) {
                        Misc.free(predicate, th);
                        Misc.free(base, th);
                        throw th;
                    }
                }
                return filterGenerator.generate(frame, residual, input.getOutput(), base, predicate, placementLo,
                        executionContext, filter.getAlgorithm(), filter.isJitEligible(), filter.getLimitCount(), false);
            }
            case ProjectPlan project -> {
                return projectionGenerator.generateProjection(frame, project, base, executionContext);
            }
            case SortPlan sort -> {
                return sortGenerator.generate(frame, sort, base, null);
            }
            case LimitPlan limit -> {
                if (limit.getApplication() == LimitPlan.Application.INPUT) {
                    return base;
                }
                final LimitBounds bounds = instantiateLimit(limit, base, executionContext);
                return new LimitRecordCursorFactory(base, bounds, null, collectRowBoundedJoins(base));
            }
            default -> {
                final IllegalStateException failure = new IllegalStateException("unknown logical operation");
                Misc.free(base, failure);
                throw failure;
            }
        }
    }

    /**
     * The parallel hash joins whose rows bound the rows of the given factory: the joins that a walk from the factory
     * reaches through factories that read at most one row of their input per row they return, so that the factory's
     * first n rows need at most the first n rows of each. Null when the walk reaches none. Projections, the SYMBOL casts
     * over a union and runtime-constant gates read their base's rows one for one, or none; the master of an ASOF or LT
     * join and the branches of a UNION ALL are inputs that their owners read so, see {@link #addLimitBoundedInput}. Any
     * other factory, such as a sort, a filter, a GROUP BY or a LIMIT, may read more rows of its input than it returns,
     * and ends the walk, as a parallel hash join does. A LIMIT over the factory and the rows that the client reads first
     * reach the same joins, see {@link LimitRecordCursorFactory} and {@link #markClientRowSource}.
     */
    @Nullable ObjList<AsyncHashJoinRecordCursorFactory> collectRowBoundedJoins(RecordCursorFactory factory) {
        // The walk keeps the inputs it has yet to visit, the branches of a UNION ALL, in a list.
        ObjList<AsyncHashJoinRecordCursorFactory> joins = null;
        ObjList<RecordCursorFactory> pendingInputs = null;
        RecordCursorFactory current = factory;
        while (current != null) {
            if (current instanceof SelectedRecordCursorFactory
                    || current instanceof VirtualRecordCursorFactory
                    || current instanceof UnionSymbolCastRecordCursorFactory
                    || current instanceof RuntimeConstGateRecordCursorFactory) {
                current = current.getBaseFactory();
                continue;
            }
            if (current instanceof AsyncHashJoinRecordCursorFactory join) {
                if (joins == null) {
                    joins = new ObjList<>();
                }
                joins.add(join);
            } else {
                for (int i = 0, n = limitBoundedInputOwners.size(); i < n; i++) {
                    if (limitBoundedInputOwners.getQuick(i) == current) {
                        if (pendingInputs == null) {
                            pendingInputs = new ObjList<>();
                        }
                        pendingInputs.add(limitBoundedInputs.getQuick(i));
                    }
                }
            }
            current = pendingInputs != null && pendingInputs.size() > 0 ? pendingInputs.popLast() : null;
        }
        return joins;
    }

    /**
     * Marks the parallel hash joins whose rows bound the query's first rows, see
     * {@link AsyncHashJoinRecordCursorFactory#markClientRowSource()}: the joins that {@link #collectRowBoundedJoins}
     * reaches from the query's factory, as a LIMIT of the query would reach them. The rows that the client reads first
     * then bound the rows that each join's first window may need.
     */
    private void markClientRowSource(RecordCursorFactory factory) {
        final ObjList<AsyncHashJoinRecordCursorFactory> joins = collectRowBoundedJoins(factory);
        if (joins != null) {
            for (int i = 0, n = joins.size(); i < n; i++) {
                joins.getQuick(i).markClientRowSource();
            }
        }
    }

    static <T extends RecordCursorFactory> T closeAfter(Closeable resource, T factory) {
        try {
            Misc.free(resource);
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        return factory;
    }

    /**
     * Builds the factory the consumer of the plan reads: the plan's own operator, see {@link #generateOperator}, under
     * the copy of its rows the consumer reads, see {@link #copyRows}.
     */
    RecordCursorFactory generate(GenerationFrame frame, LogicalPlan plan, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory;
        if (plan instanceof AggregatePlan producer && producer.getReaderCount() > 0) {
            factory = generateProducer(frame, producer, executionContext);
        } else {
            factory = generateOperator(frame, plan, executionContext);
        }
        return copyRows(plan, factory);
    }

    /**
     * Builds a MASTER_SUFFIX LIMIT over {@code limited}, its child or the sort under the child's projections, which reads
     * the join. The master scan of the join returns the last rows the LIMIT asks for, see
     * {@link FilterFactoryGenerator#instantiateMasterSuffixLimit}.
     */
    RecordCursorFactory generateMasterSuffixLimit(GenerationFrame frame, LimitPlan limit, LogicalPlan limited, SqlExecutionContext executionContext)
            throws SqlException {
        final LimitPlan outerLimit = frame.masterSuffixLimit;
        final JoinPlan outerJoin = frame.masterSuffixJoin;
        final ScanPlan outerScan = frame.masterSuffixScan;
        final MasterSuffixRows outerSuffixRows = frame.masterSuffixRows;
        final boolean isOuterMasterBuilding = frame.isMasterSuffixMasterBuilding;
        frame.masterSuffixLimit = limit;
        frame.masterSuffixJoin = PlanToFactoryRules.masterSuffixJoin(limit);
        frame.masterSuffixScan = PlanToFactoryRules.masterSuffixScan(limit);
        frame.masterSuffixRows = null;
        frame.isMasterSuffixMasterBuilding = false;
        final RecordCursorFactory base;
        final MasterSuffixRows masterSuffixRows;
        try {
            base = generate(frame, limited, executionContext);
            masterSuffixRows = frame.masterSuffixRows;
        } finally {
            frame.masterSuffixLimit = outerLimit;
            frame.masterSuffixJoin = outerJoin;
            frame.masterSuffixScan = outerScan;
            frame.masterSuffixRows = outerSuffixRows;
            frame.isMasterSuffixMasterBuilding = isOuterMasterBuilding;
        }
        return new LimitRecordCursorFactory(base, instantiateLimit(limit, base, executionContext), masterSuffixRows);
    }

    /**
     * Builds the factory of the plan's own operator, without the copy its consumer reads, see {@link #generate}: a
     * decorrelation domain a read reaches before the generator reaches the domain builds the domain this way, as does a
     * read that builds its producer's plan again.
     */
    RecordCursorFactory generateOperator(GenerationFrame frame, LogicalPlan plan, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory factory = switch (plan) {
            case WindowPlan window -> windowGenerator.generateWindow(frame, window, null, false, executionContext);
            case ProjectPlan project when PlanToFactoryRules.generatedWindow(project) instanceof WindowPlan window ->
                    windowGenerator.generateWindow(frame, window, project, false, executionContext);
            case ProjectPlan project
                    when PlanToFactoryRules.generatedWindowJoin(project) instanceof WindowJoinPlan windowJoin ->
                    joinGenerator.generateWindowJoin(frame, windowJoin, project, executionContext);
            case LatestByPlan latest when PlanToFactoryRules.latestByScan(latest) instanceof ScanPlan scan ->
                    scanGenerator.generateLatestBy(frame, latest, scan, executionContext);
            case LatestByPlan latest -> latestByGenerator.generateLatestBy(frame, latest, executionContext);
            case SampleByPlan sample -> sampleByGenerator.generateSampleBy(frame, sample, executionContext);
            case FillPlan fill -> {
                final RecordCursorFactory base = generate(frame, fill.getChild(), executionContext);
                yield sampleByGenerator.generateFill(frame, fill, fill.getChild().getOutput(), base, executionContext);
            }
            case ScanPlan scan -> scanGenerator.generateScan(frame, scan, executionContext);
            case FunctionSourcePlan source -> scanGenerator.generateFunctionSource(source, executionContext);
            case DistinctPlan distinct -> aggregateGenerator.generateDistinct(frame, distinct, null, executionContext);
            case LimitPlan limit when LogicalPlans.hasSortUnderStableProjects(limit.getChild()) ->
                    sortGenerator.generateSortedLimit(frame, limit.getChild(), limit, executionContext);
            case AggregatePlan aggregate -> aggregateGenerator.generateAggregate(frame, aggregate, executionContext);
            case DomainReadPlan read -> generateDomainRead(frame, read, executionContext);
            case SourceReadPlan read -> generateSourceRead(frame, read, executionContext);
            case HorizonJoinPlan horizon -> aggregateGenerator.generateHorizonJoin(frame, horizon, executionContext);
            case JoinPlan join -> joinGenerator.generateJoin(frame, join, executionContext);
            case WindowJoinPlan windowJoin ->
                    joinGenerator.generateWindowJoin(frame, windowJoin, null, executionContext);
            case SetOperationPlan operation -> setOperationGenerator.generate(frame, operation, executionContext);
            case GuardedReadPlan read -> generateGuardedRead(frame, read, executionContext);
            default -> generateUnary(frame, plan, executionContext);
        };
        return verifiedOperator(plan, factory);
    }

    /**
     * Builds the DISTINCT of the single SYMBOL key of the aggregate from the posting index its scan reads, see
     * {@link PlanToFactoryRules.AggregateFactory#POSTING_DISTINCT}.
     */
    RecordCursorFactory generatePostingDistinct(GenerationFrame frame, AggregatePlan aggregate, SqlExecutionContext executionContext)
            throws SqlException {
        return scanGenerator.generatePostingDistinct(frame, aggregate, PlanToFactoryRules.postingDistinctScan(aggregate), executionContext);
    }

    /**
     * Builds the factory of the source a parallel consumer reads: without the filter the consumer steals from it into
     * {@code stolen}, see {@link #generateStolenFilter}, or whole when {@code stolen} is null.
     */
    RecordCursorFactory generateSource(GenerationFrame frame, LogicalPlan source, @Nullable PreparedFilter stolen,
                                       SqlExecutionContext executionContext) throws SqlException {
        return stolen != null
                ? generateStolenFilter(frame, PlanToFactoryRules.stolenFilter(source), stolen, executionContext)
                : generate(frame, source, executionContext);
    }

    /**
     * Builds the factory under {@code filter}, the node the plan records a parallel consumer steals, without the
     * filter, and prepares the filter over it in {@code target}, which owns the filter function from then on, also on
     * failure. The caller owns the returned factory.
     */
    RecordCursorFactory generateStolenFilter(GenerationFrame frame, @Nullable FilterPlan filter, PreparedFilter target, SqlExecutionContext executionContext)
            throws SqlException {
        if (filter == null) {
            throw new IllegalStateException("stolen filter is not planned");
        }
        final LogicalPlan input = filter.getChild();
        final BoundExpression predicate = filter.getPredicate();
        final ScanPlan scan = PlanToFactoryRules.fusedScan(filter);
        final RecordCursorFactory leaf;
        if (scan != null) {
            leaf = scanGenerator.generateFiltered(frame, scan, predicate, target, executionContext);
        } else {
            leaf = generate(frame, input, executionContext);
            try {
                final Function function = functionInstantiator.instantiate(predicate, input.getOutput(), leaf.getMetadata(), executionContext);
                target.of(predicate, input.getOutput(), function, filter.isJitEligible());
                if (input instanceof FunctionSourcePlan source) {
                    scanGenerator.configurePushdown(source, leaf, predicate, executionContext);
                }
            } catch (Throwable th) {
                Misc.free(leaf, th);
                throw th;
            }
        }
        if (target.getFilter() == null) {
            final IllegalStateException failure = new IllegalStateException("stolen filter has no filter over the factory under it");
            Misc.free(leaf, failure);
            throw failure;
        }
        return leaf;
    }

    /**
     * Records an input whose owner reads at most one row of it per row the owner returns, so that a LIMIT over the
     * owner, or the rows that the client reads first, bounds the input's rows; see {@link #collectRowBoundedJoins}.
     */
    void addLimitBoundedInput(RecordCursorFactory owner, RecordCursorFactory input) {
        limitBoundedInputOwners.add(owner);
        limitBoundedInputs.add(input);
    }

    /**
     * Instantiates the bounds of the LIMIT for the caller to hand over at once. Frees the factory the LIMIT applies to
     * on failure.
     */
    LimitBounds instantiateLimit(LimitPlan limit, RecordCursorFactory base, SqlExecutionContext executionContext) throws SqlException {
        Function lo = null;
        final Function hi;
        try {
            lo = functionInstantiator.instantiate(limit.getLo(), emptySchema, executionContext);
            hi = limit.getHi() == null ? null : functionInstantiator.instantiate(limit.getHi(), emptySchema, executionContext);
        } catch (Throwable th) {
            Misc.free(lo, th);
            Misc.free(base, th);
            throw th;
        }
        return new LimitBounds(lo, hi, limit.getPosition());
    }

    private static class RecordCursorFactoryStub implements RecordCursorFactory {
        private final int modelType;
        private final String tableName;
        private final String typeName;
        private RecordCursorFactory factory;

        protected RecordCursorFactoryStub(ExecutionModel model, RecordCursorFactory factory) {
            this.modelType = model.getModelType();
            this.tableName = Chars.toString(model.getTableName());
            this.typeName = model.getTypeName();
            this.factory = factory;
        }

        @Override
        public void close() {
            factory = Misc.free(factory);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (factory != null) {
                return factory.getCursor(executionContext);
            } else {
                return null;
            }
        }

        @Override
        public RecordMetadata getMetadata() {
            return null;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type(typeName);

            if (tableName != null) {
                sink.meta(modelType == CREATE_MAT_VIEW ? "view" : "table").val(tableName);
            }
            if (factory != null) {
                sink.child(factory);
            }
        }
    }

}
