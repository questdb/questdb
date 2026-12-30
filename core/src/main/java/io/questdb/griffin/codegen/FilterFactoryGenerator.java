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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.async.PageFrameReduceTaskFactory;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.BorrowedConjunctsFunction;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.join.ArrayUnnestSource;
import io.questdb.griffin.engine.join.JsonUnnestSource;
import io.questdb.griffin.engine.join.UnnestFanOut;
import io.questdb.griffin.engine.join.UnnestSource;
import io.questdb.griffin.engine.table.AdaptiveSymbolPatternRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncFilterFanOut;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.LatestByCompiledFilter;
import io.questdb.griffin.engine.table.MasterSuffixLimitFunction;
import io.questdb.griffin.engine.table.MasterSuffixRows;
import io.questdb.griffin.engine.table.RecordFanOut;
import io.questdb.griffin.engine.table.RuntimeConstGateRecordCursorFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.jit.CompiledCountOnlyFilter;
import io.questdb.jit.CompiledFilter;
import io.questdb.jit.CompiledFilterIRSerializer;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BoolList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

final class FilterFactoryGenerator implements Mutable {
    private static final Log LOG = LogFactory.getLog(FilterFactoryGenerator.class);
    private final CairoConfiguration configuration;
    // The conjuncts of a filter function, see shareResidual().
    private final ObjList<Function> conjunctSink = new ObjList<>();
    private final BoundExpressionRewriter expressionRewriter;
    private final FunctionInstantiator functionInstantiator;
    private final boolean isJitDebugEnabled;
    // The bind variables the JIT serializes for a conjunct isJitConjunct() tries, which it frees.
    private final ObjList<Function> jitConjunctBindVars = new ObjList<>();
    // Whether the JIT accepted each conjunct isJitConjunct() tried, in the order it tried them.
    private final BoolList jitConjunctVerdicts = new BoolList();
    private final BoundExpressionRewriter.ConjunctTest jitConjuncts = this::isJitConjunct;
    private final MemoryCARW jitIRMem;
    private final CompiledFilterIRSerializer jitIRSerializer;
    private final IntHashSet latestByColumns = new IntHashSet();
    private final PageFrameReduceTaskFactory reduceTaskFactory;
    // Whether a conjunct the JIT declined keeps every later conjunct in the Java filter, see isJitConjunct().
    private boolean isJitConjunctOrderFixed;
    private boolean isJitNullChecksEnabled = true;
    // The context, input and metadata of the filter whose conjuncts isJitConjunct() tries, see tryCompilePartialJit().
    private SqlExecutionContext jitConjunctContext;
    private OutputSchema jitConjunctInput;
    private RecordMetadata jitConjunctMetadata;

    FilterFactoryGenerator(
            CairoConfiguration configuration,
            CharacterStore characterStore,
            MemoryCARW jitIRMem,
            PageFrameReduceTaskFactory reduceTaskFactory,
            FunctionInstantiator functionInstantiator,
            BoundExpressionRewriter expressionRewriter,
            StringSink tmpSink,
            IntList tmpIndexes,
            IntList tmpValues,
            LongList tmpLongs
    ) {
        this.configuration = configuration;
        this.jitIRMem = jitIRMem;
        this.reduceTaskFactory = reduceTaskFactory;
        this.functionInstantiator = functionInstantiator;
        this.expressionRewriter = expressionRewriter;
        this.jitIRSerializer = new CompiledFilterIRSerializer(characterStore, tmpSink, tmpIndexes, tmpValues, tmpLongs);
        this.isJitDebugEnabled = configuration.isSqlJitDebugEnabled();
    }

    @Override
    public void clear() {
        if (latestByColumns.size() > 0) {
            latestByColumns.clear();
        }
    }

    /**
     * Adds to {@code columns} the columns that only the JIT reads: it compiles the call a constant was folded from, see
     * {@link ConstantExpression#getSource()}, such as {@code d + null}, and a page frame may hold no data for a column
     * the consumer of the filter doesn't know of. Skips a column the input no longer has, as the JIT declines its call.
     */
    private static void collectFoldedColumnIndexes(BoundExpression expression, OutputSchema input, IntHashSet columns, boolean isFolded) {
        if (expression instanceof ColumnExpression column) {
            final int index = isFolded ? input.getColumnIndexById(column.getColumnId()) : -1;
            if (index >= 0) {
                columns.add(index);
            }
        } else if (expression instanceof ConstantExpression constant) {
            if (constant.getSource() != null) {
                collectFoldedColumnIndexes(constant.getSource(), input, columns, true);
            }
        } else if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectFoldedColumnIndexes(call.argumentAt(i), input, columns, isFolded);
            }
        }
    }

    /**
     * Frees what the JIT compiled into the prepared filter before it declined; a failure to free it fails with the
     * decline.
     */
    private static void freeDeclinedJit(PreparedFilter target, Exception decline) throws SqlException {
        final Throwable cleanup = target.freeJit();
        if (cleanup != null) {
            decline.addSuppressed(cleanup);
            if (decline instanceof SqlException sqlException) {
                throw sqlException;
            }
            throw (LimitOverflowException) decline;
        }
    }

    /**
     * Consumes the factory, which holds what the generator placed from {@code placementLo} on, and
     * a constant Boolean filter, including on failure: keeps the factory when the filter folds to true, else replaces it
     * with an empty one, see {@link GenerationFrame#emptied}.
     */
    private static RecordCursorFactory generateFolded(GenerationFrame frame, int placementLo, RecordCursorFactory factory, Function filter, boolean isTrue) {
        assert filter.isConstant() && filter.getBool(null) == isTrue : "folded filter differs from its constant";
        final Throwable failure = Misc.freeBestEffort(null, filter);
        if (failure != null) {
            Misc.free(factory, failure);
            CairoException.rethrowCleanupFailure(failure);
        }
        return isTrue ? factory : frame.emptied(placementLo, frame.placementMark(), factory);
    }

    /**
     * Whether {@code input} is the output of the master scan whose last rows the MASTER_SUFFIX LIMIT of the frame reads.
     */
    private static boolean isMasterSuffixInput(GenerationFrame frame, OutputSchema input) {
        return frame.masterSuffixLimit != null && frame.masterSuffixScan.getOutput() == input;
    }

    private void clearJitScratch(Throwable failure) {
        final boolean hasPrimary = failure != null;
        failure = Misc.clearBestEffort(failure, jitIRSerializer);
        try {
            jitIRMem.truncate();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        if (!hasPrimary) {
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * Compiles a filter of the rows of the factory of {@code metadata}, and its count-only variant when
     * {@code isCountOnlyCompiled}. Reads no bind variable value and opens no cursor, so a runtime constant, such as an
     * interval bound of the scan, fails only when the cursor opens, and a filter compiled under one bind value holds
     * under another. Throws the JIT's decline, leaving what it compiled in the prepared filter.
     */
    private void compileJit(GenerationFrame frame, PreparedFilter target, boolean isCountOnlyCompiled, BoundExpression predicate,
                            OutputSchema input, RecordMetadata metadata, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<Function> bindVarFunctions = frame.functions;
        bindVarFunctions.clear();
        CompiledFilter compiledFilter = null;
        CompiledCountOnlyFilter compiledCountOnlyFilter = null;
        try {
            final int jitOptions;
            Throwable cleanupFailure = null;
            try {
                final boolean isScalarForced = executionContext.getJitMode() == SqlJitMode.JIT_MODE_FORCE_SCALAR;
                jitIRSerializer.of(jitIRMem, executionContext, metadata, input, bindVarFunctions);
                jitOptions = jitIRSerializer.serialize(predicate, isScalarForced, isJitDebugEnabled, isJitNullChecksEnabled);
                compiledFilter = new CompiledFilter();
                compiledFilter.compile(jitIRMem, jitOptions);
                if (isCountOnlyCompiled) {
                    compiledCountOnlyFilter = new CompiledCountOnlyFilter();
                    compiledCountOnlyFilter.compile(jitIRMem, jitOptions);
                }
            } catch (Throwable th) {
                cleanupFailure = th;
                throw th;
            } finally {
                clearJitScratch(cleanupFailure);
            }
            target.setJit(compiledFilter, compiledCountOnlyFilter, new ObjList<>(bindVarFunctions));
        } catch (Throwable th) {
            target.setJit(compiledFilter, compiledCountOnlyFilter, null);
            final Throwable cleanup = Misc.freeObjListBestEffort(null, bindVarFunctions);
            bindVarFunctions.clear();
            if (cleanup != null) {
                th.addSuppressed(cleanup);
            }
            throw th;
        }
        bindVarFunctions.clear();
    }

    private RecordCursorFactory generateParallel(
            GenerationFrame frame,
            BoundExpression predicate,
            OutputSchema input,
            RecordCursorFactory base,
            Function filter,
            SqlExecutionContext executionContext,
            boolean isJitEligible,
            BoundExpression limitCount,
            boolean isPreTouched
    ) throws SqlException {
        final IntHashSet columns = new IntHashSet();
        try {
            collectColumnIndexes(predicate, input, columns);
        } catch (Throwable th) {
            Misc.free(filter, th);
            Misc.free(base, th);
            throw th;
        }
        if (isJitEligible) {
            final RecordCursorFactory jitFactory = tryGenerateJitFilter(
                    frame, base, filter, columns, executionContext,
                    predicate, input, isPreTouched, limitCount
            );
            if (jitFactory != null) {
                return jitFactory;
            }
        }
        AsyncFilterFanOut fanOut = null;
        Function limit = null;
        final ObjList<Function> workerFilters;
        try {
            if (limitCount != null) {
                fanOut = instantiateFanOut(frame, input, base.getMetadata(), executionContext);
                limit = instantiateLimit(frame, limitCount, input, executionContext);
            }
            workerFilters = functionInstantiator.instantiateWorkers(predicate, input, base.getMetadata(), filter,
                    executionContext.getSharedQueryWorkerCount(), executionContext);
        } catch (Throwable th) {
            Misc.free(fanOut, th);
            Misc.free(limit, th);
            Misc.free(filter, th);
            Misc.free(base, th);
            throw th;
        }
        return generateJavaFilter(base, filter, true, columns, workerFilters, limit,
                limitCount == null ? 0 : limitCount.getPosition(), isPreTouched, fanOut, executionContext);
    }

    /**
     * The counter of the UNNEST rows for each master row of the MASTER_SUFFIX LIMIT of the frame, when the parallel
     * filter over the scan with output {@code input} counts them, see {@link ScanPlan#getCountedUnnest()}; otherwise
     * null. Precedes {@link #instantiateLimit}, after which the frame holds that LIMIT no longer.
     */
    private @Nullable AsyncFilterFanOut instantiateFanOut(
            GenerationFrame frame,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final UnnestSpec unnest = isMasterSuffixInput(frame, input) ? frame.masterSuffixScan.getCountedUnnest() : null;
        if (unnest == null) {
            return null;
        }
        final int workerCount = ParallelWorkers.count(executionContext);
        final ObjList<RecordFanOut> workers = new ObjList<>(workerCount);
        RecordFanOut owner = null;
        try {
            owner = instantiateUnnestFanOut(unnest, input, metadata, executionContext);
            for (int i = 0; i < workerCount; i++) {
                workers.add(instantiateUnnestFanOut(unnest, input, metadata, executionContext));
            }
        } catch (Throwable th) {
            Misc.free(owner, th);
            Misc.freeObjList(workers, th);
            throw th;
        }
        return new AsyncFilterFanOut(configuration, owner, workers);
    }

    private UnnestFanOut instantiateUnnestFanOut(
            UnnestSpec unnest,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ObjList<BoundExpression> expressions = unnest.getExpressions();
        final int expressionCount = expressions.size();
        final ObjList<Function> functions = new ObjList<>(expressionCount);
        final ObjList<UnnestSource> sources = new ObjList<>(expressionCount);
        try {
            for (int i = 0; i < expressionCount; i++) {
                final Function function = functionInstantiator.instantiate(expressions.getQuick(i), input, metadata, executionContext);
                functions.add(function);
                sources.add(unnest.getJsonColumnNames().getQuiet(i) != null
                        ? JsonUnnestSource.newCountOnly(function) : new ArrayUnnestSource(function));
            }
            return new UnnestFanOut(functions, sources);
        } catch (Throwable th) {
            Misc.freeObjListIfCloseable(sources, th);
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * Whether the JIT serializes the conjunct over the input of the filter {@link #tryCompilePartialJit} splits, which
     * it records in {@link #jitConjunctVerdicts}. Frees the bind variables the serialization took. The JIT runs its
     * conjuncts before the Java filter runs those it declines, so once it declines a conjunct that may fail on a column
     * value, see {@link Fallibility#mayFailOnColumnValue}, or that draws random values, see {@link BoundExpression#RANDOM},
     * which it would draw for other rows, it takes no later conjunct: the Java filter evaluates the conjunct on the rows
     * the conjuncts written before it keep, as it does with the JIT off.
     */
    private boolean isJitConjunct(BoundExpression conjunct) {
        if (isJitConjunctOrderFixed) {
            jitConjunctVerdicts.add(false);
            return false;
        }
        Throwable failure = null;
        try {
            jitIRSerializer.of(jitIRMem, jitConjunctContext, jitConjunctMetadata, jitConjunctInput, jitConjunctBindVars);
            jitIRSerializer.serialize(conjunct, false, false, isJitNullChecksEnabled);
            jitConjunctVerdicts.add(true);
            return true;
        } catch (SqlException | LimitOverflowException decline) {
            jitConjunctVerdicts.add(false);
            isJitConjunctOrderFixed = Fallibility.mayFailOnColumnValue(conjunct) || (conjunct.getFunctionFlags() & BoundExpression.RANDOM) != 0;
            return false;
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            clearJitScratch(failure);
            final Throwable cleanup = Misc.freeObjListBestEffort(null, jitConjunctBindVars);
            jitConjunctBindVars.clear();
            if (failure == null) {
                CairoException.rethrowCleanupFailure(cleanup);
            } else if (cleanup != null) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    private Function positivePattern(GenerationFrame frame, FunctionExpression pattern, OutputSchema input, RecordMetadata metadata,
                                     SqlExecutionContext executionContext) throws SqlException {
        if (!MatchSymbolFunctionFactory.isNegatedPattern(pattern)) {
            return functionInstantiator.instantiate(pattern, input, metadata, executionContext);
        }
        if (pattern.isNot()) {
            return functionInstantiator.instantiate(pattern.argumentAt(0), input, metadata, executionContext);
        }
        final ObjList<Function> arguments = frame.functions;
        final IntList positions = frame.intListA;
        arguments.clear();
        positions.clear();
        try {
            for (int i = 0; i < 2; i++) {
                arguments.add(functionInstantiator.instantiate(pattern.argumentAt(i), input, metadata, executionContext));
                positions.add(pattern.getArgumentPosition(i));
            }
            final Function match = MatchSymbolFunctionFactory.positivePatternFactory(pattern).newInstance(pattern.getPosition(),
                    arguments, positions, configuration, executionContext);
            arguments.clear();
            return match;
        } catch (Throwable th) {
            Misc.freeObjList(arguments, th);
            throw th;
        } finally {
            arguments.clear();
        }
    }

    /**
     * Compiles the predicate, which operator planning records as eligible for the JIT, into the prepared filter's JIT
     * filters, see {@link #compileJit}, and returns whether the JIT accepted it. When the JIT declines the predicate,
     * and {@code isPartialAllowed}, compiles the conjuncts of the predicate the JIT accepts each on its own instead,
     * see {@link CompiledFilter#isPartial}, with no count-only filter: the consumer then evaluates the residual filter
     * of the other conjuncts on the rows the compiled filter keeps, so that one conjunct the JIT cannot compile does
     * not cost the JIT of the rest of the filter, which a planner that pushed fewer conjuncts into the scan would keep.
     * On a final decline frees what it compiled and logs the decline at debug level, after which the caller falls back
     * to the Java filter, which EXPLAIN shows; a failure to free it fails with the decline.
     */
    private boolean tryCompileJit(GenerationFrame frame, PreparedFilter target, boolean isCountOnlyCompiled, BoundExpression predicate,
                                  OutputSchema input, RecordMetadata metadata, boolean isPartialAllowed,
                                  SqlExecutionContext executionContext) throws SqlException {
        try {
            compileJit(frame, target, isCountOnlyCompiled, predicate, input, metadata, executionContext);
            return true;
        } catch (SqlException | LimitOverflowException decline) {
            freeDeclinedJit(target, decline);
            if (isPartialAllowed && predicate instanceof FunctionExpression call && call.isAnd()
                    && tryCompilePartialJit(frame, target, predicate, input, metadata, executionContext)) {
                return true;
            }
            LOG.debug()
                    .$("JIT declined the filter, falling back to the Java filter [ex=").$safe(decline.getFlyweightMessage())
                    .$(", fd=").$(executionContext.getRequestFd()).I$();
            return false;
        }
    }

    /**
     * The residual filter of a partial JIT filter over {@code filter}, the filter function of the prepared filter or
     * one of its per-worker clones: the conjuncts of {@code filter} the JIT declined, which it borrows, see
     * {@link PreparedFilter#setResidualConjuncts}. Null when {@code filter} holds another number of conjuncts than the
     * predicate, as when its instantiation folded one of them.
     */
    private @Nullable Function residualOf(Function filter, PreparedFilter target) {
        conjunctSink.clear();
        AndFunctionFactory.collectConjuncts(filter, conjunctSink);
        try {
            if (conjunctSink.size() != target.getResidualConjunctCount()) {
                return null;
            }
            final IntList positions = target.getResidualConjuncts();
            final ObjList<Function> conjuncts = new ObjList<>(positions.size());
            for (int i = 0, n = positions.size(); i < n; i++) {
                conjuncts.add(conjunctSink.getQuick(positions.getQuick(i)));
            }
            return new BorrowedConjunctsFunction(conjuncts);
        } finally {
            conjunctSink.clear();
        }
    }

    /**
     * Gives the prepared filter of a partial JIT filter its residual filter and the per-worker clones of that, which
     * borrow the conjuncts the JIT declined from the filter and its clones, so that every conjunct, and every
     * sub-query it reads, has one instance per filter instance, which the filter initializes once per execution.
     * Leaves the prepared filter without one when a filter instance does not hold the conjuncts of the predicate: the
     * consumer then evaluates the filter itself on the rows the compiled filter keeps, see
     * {@link io.questdb.griffin.engine.table.AsyncFilter#getResidualFilter}. Runs once the prepared filter holds its
     * filter and its per-worker clones.
     */
    private void shareResidual(PreparedFilter target) {
        final CompiledFilter compiledFilter = target.getCompiledFilter();
        if (compiledFilter == null || !compiledFilter.isPartial()) {
            return;
        }
        final Function residual = residualOf(target.getFilter(), target);
        if (residual == null) {
            return;
        }
        final ObjList<Function> workers = target.getWorkers();
        ObjList<Function> residualWorkers = null;
        if (workers != null) {
            residualWorkers = new ObjList<>(workers.size());
            for (int i = 0, n = workers.size(); i < n; i++) {
                final Function worker = residualOf(workers.getQuick(i), target);
                if (worker == null) {
                    return;
                }
                residualWorkers.add(worker);
            }
        }
        target.setResidual(residual, residualWorkers);
    }

    /**
     * Compiles the conjuncts of the predicate, an AND, that the JIT accepts each on its own and that may run before the
     * conjuncts it declines, see {@link #isJitConjunct}, when there are some and not all, marks the compiled filter partial, see {@link CompiledFilter#markPartial}, and records in the prepared
     * filter which conjuncts the JIT declined, see {@link PreparedFilter#setResidualConjuncts}, for
     * {@link #shareResidual}. Returns whether it compiled them; frees what it compiled when the JIT declines them
     * together.
     */
    private boolean tryCompilePartialJit(GenerationFrame frame, PreparedFilter target, BoundExpression predicate, OutputSchema input,
                                         RecordMetadata metadata, SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression jitPredicate;
        jitConjunctContext = executionContext;
        jitConjunctInput = input;
        jitConjunctMetadata = metadata;
        try {
            jitPredicate = expressionRewriter.retainConjuncts(predicate, jitConjuncts);
            if (jitPredicate == null || jitPredicate == predicate) {
                return false;
            }
            target.setResidualConjuncts(jitConjunctVerdicts);
        } finally {
            jitConjunctContext = null;
            jitConjunctInput = null;
            jitConjunctMetadata = null;
            jitConjunctVerdicts.clear();
            isJitConjunctOrderFixed = false;
        }
        try {
            compileJit(frame, target, false, jitPredicate, input, metadata, executionContext);
        } catch (SqlException | LimitOverflowException decline) {
            freeDeclinedJit(target, decline);
            return false;
        }
        target.getCompiledFilter().markPartial();
        return true;
    }

    static void collectColumnIndexes(BoundExpression expression, OutputSchema input, IntHashSet columns) {
        if (expression instanceof ColumnExpression column) {
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0) {
                throw new IllegalStateException("bound filter input has changed");
            }
            columns.add(index);
        } else if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectColumnIndexes(call.argumentAt(i), input, columns);
            }
        }
    }

    /**
     * Wraps the filter of a LATEST BY scan in a {@link LatestByCompiledFilter}, which adopts it, when operator planning
     * records the predicate as eligible for the JIT, see {@link io.questdb.griffin.plan.logical.ScanPlan#isResidualJitEligible},
     * and the JIT compiles it over the columns of the scan; otherwise returns the filter.
     */
    Function compileLatestBy(
            GenerationFrame frame,
            Function filter,
            BoundExpression predicate,
            OutputSchema input,
            RecordMetadata metadata,
            boolean isJitEligible,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!isJitEligible) {
            return filter;
        }
        final PreparedFilter jit = frame.pushPreparedFilter();
        Throwable primary = null;
        try {
            if (!tryCompileJit(frame, jit, false, predicate, input, metadata, false, executionContext)) {
                return filter;
            }
            latestByColumns.clear();
            collectColumnIndexes(predicate, input, latestByColumns);
            collectFoldedColumnIndexes(predicate, input, latestByColumns, false);
            final IntList filterColumnIndexes = new IntList(latestByColumns.size());
            for (int i = 0, n = latestByColumns.size(); i < n; i++) {
                filterColumnIndexes.add(latestByColumns.get(i));
            }
            final Function result = new LatestByCompiledFilter(configuration, filter, jit.getCompiledFilter(), jit.getBindVarFunctions(), filterColumnIndexes);
            jit.setJit(null, null, null);
            return result;
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            frame.popPreparedFilter(primary);
        }
    }

    /**
     * Consumes both executable roots on entry, including on failure; applies the filter as {@code algorithm}, which
     * operator planning records, says: folds it, gates the base on it, or builds the parallel or the serial filter,
     * the parallel one compiled by the JIT when operator planning records it as eligible, {@code isJitEligible}, and
     * the JIT accepts it. The base holds what the generator placed from {@code placementLo} on, see
     * {@link GenerationFrame#placementMark}.
     */
    RecordCursorFactory generate(
            GenerationFrame frame,
            BoundExpression predicate,
            OutputSchema input,
            RecordCursorFactory base,
            Function filter,
            int placementLo,
            SqlExecutionContext executionContext,
            FilterPlan.Algorithm algorithm,
            boolean isJitEligible,
            BoundExpression limitCount,
            boolean isPreTouched
    ) throws SqlException {
        assert algorithm.isFolded() || (algorithm == FilterPlan.Algorithm.GATE) == filter.isRuntimeConstant() : "filter algorithm differs from its function";
        assert !isJitEligible || algorithm == FilterPlan.Algorithm.PARALLEL : "JIT eligibility planned for a filter that does not run in parallel";
        return switch (algorithm) {
            case FOLDED_TRUE -> generateFolded(frame, placementLo, base, filter, true);
            case FOLDED_FALSE -> generateFolded(frame, placementLo, base, filter, false);
            case GATE -> new RuntimeConstGateRecordCursorFactory(base, filter);
            case PARALLEL ->
                    generateParallel(frame, predicate, input, base, filter, executionContext, isJitEligible, limitCount, isPreTouched);
            case SERIAL, WINDOW_KEEP_FLAG -> new FilteredRecordCursorFactory(base, filter);
        };
    }

    /**
     * Filters the factory as {@code algorithm} says, see
     * {@link #generate(GenerationFrame, BoundExpression, OutputSchema, RecordCursorFactory, Function, int, SqlExecutionContext, FilterPlan.Algorithm, boolean, BoundExpression, boolean)},
     * with a filter the JIT does not compile, that stops at no LIMIT count and does not pre-touch the columns it reads.
     */
    RecordCursorFactory generate(
            GenerationFrame frame,
            BoundExpression predicate,
            OutputSchema input,
            RecordCursorFactory base,
            Function filter,
            int placementLo,
            SqlExecutionContext executionContext,
            FilterPlan.Algorithm algorithm
    ) throws SqlException {
        final boolean isJitEligible = false;
        final boolean isPreTouched = false;
        return generate(frame, predicate, input, base, filter, placementLo, executionContext, algorithm, isJitEligible, null, isPreTouched);
    }

    /**
     * Consumes the covering factory and filter, including on failure; builds the parallel filter when
     * {@code isParallel}, as operator planning records it, else the serial one.
     */
    RecordCursorFactory generateCovering(
            GenerationFrame frame, BoundExpression predicate, OutputSchema input, CoveringIndexRecordCursorFactory base, Function filter,
            SqlExecutionContext executionContext, boolean isParallel, BoundExpression limitCount, boolean isPreTouched
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(base);
        frame.own(filter);
        try {
            Function limit = null;
            ObjList<Function> workers = null;
            IntHashSet columns = null;
            if (isParallel) {
                if (limitCount != null) {
                    limit = frame.own(instantiateLimit(frame, limitCount, input, executionContext));
                }
                columns = new IntHashSet();
                collectColumnIndexes(predicate, input, columns);
                workers = frame.ownList(ParallelWorkers.cloneFunction(
                        functionInstantiator, predicate, input, base.getMetadata(), filter,
                        ParallelWorkers.count(executionContext), executionContext
                ));
            }
            final int limitPosition = limitCount == null ? 0 : limitCount.getPosition();
            frame.commitResources(mark);
            return generateJavaFilter(base, filter, isParallel, columns, workers,
                    limit, limitPosition, isPreTouched, null, executionContext);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Consumes the base, filter, worker functions, limit and fan-out on entry, including on failure.
     */
    RecordCursorFactory generateJavaFilter(
            RecordCursorFactory base,
            Function filter,
            boolean isParallel,
            @Nullable IntHashSet columns,
            @Nullable ObjList<Function> workers,
            @Nullable Function limit,
            int limitPosition,
            boolean isPreTouched,
            @Nullable AsyncFilterFanOut fanOut,
            SqlExecutionContext executionContext
    ) {
        if (isParallel) {
            assert columns != null;
            return new AsyncFilteredRecordCursorFactory(
                    executionContext.getCairoEngine(), configuration, executionContext.getMessageBus(),
                    base, filter, columns, reduceTaskFactory, workers, limit, limitPosition,
                    executionContext.getSharedQueryWorkerCount(), isPreTouched, fanOut
            );
        }
        assert workers == null && fanOut == null;
        try {
            Misc.free(limit);
        } catch (Throwable th) {
            Misc.free(filter, th);
            Misc.free(base, th);
            throw th;
        }
        return new FilteredRecordCursorFactory(base, filter);
    }

    /**
     * Instantiates the filter the join step applies to its joined rows over the factory and filters the factory with
     * it, see {@link #generatePostJoin(GenerationFrame, JoinInput, BoundExpression, RecordCursorFactory, Function, int, SqlExecutionContext)}.
     * Consumes the factory on entry, including on failure.
     */
    RecordCursorFactory generatePostJoin(
            GenerationFrame frame,
            JoinInput step,
            BoundExpression predicate,
            RecordCursorFactory base,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function filter;
        try {
            filter = functionInstantiator.instantiate(predicate, step.getOutput(), base.getMetadata(), executionContext);
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return generatePostJoin(frame, step, predicate, base, filter, placementLo, executionContext);
    }

    /**
     * Filters the factory, which holds what the generator placed from {@code placementLo} on, with
     * the filter the join step applies to its joined rows, as {@link JoinInput#getFilterAlgorithm} says. The joined
     * rows are not the rows of the target scan of an UPDATE. Consumes both executable roots on entry, including on
     * failure.
     */
    RecordCursorFactory generatePostJoin(
            GenerationFrame frame,
            JoinInput step,
            BoundExpression predicate,
            RecordCursorFactory base,
            Function filter,
            int placementLo,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return generate(frame, predicate, step.getOutput(), base, filter, placementLo, executionContext, step.getFilterAlgorithm());
    }

    /**
     * The LIMIT count a parallel filter over the scan with output {@code input} stops at; over the master scan of a
     * MASTER_SUFFIX LIMIT, the count that LIMIT sets.
     */
    Function instantiateLimit(GenerationFrame frame, BoundExpression limitCount, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        return isMasterSuffixInput(frame, input)
                ? instantiateMasterSuffixLimit(frame, executionContext)
                : functionInstantiator.instantiate(limitCount, input, executionContext);
    }

    /**
     * The count of the last rows of the master scan the MASTER_SUFFIX LIMIT of the frame sets, which controls those
     * rows through the {@link MasterSuffixRows} it records on the frame. The frame holds the LIMIT no longer, so that
     * another factory of the same scan, such as one of a source read, reads every row of it.
     */
    MasterSuffixLimitFunction instantiateMasterSuffixLimit(GenerationFrame frame, SqlExecutionContext executionContext) throws SqlException {
        assert frame.isMasterSuffixMasterBuilding : "a build other than the master input of its join takes the MASTER_SUFFIX LIMIT";
        final LimitPlan limit = frame.masterSuffixLimit;
        final OutputSchema input = frame.masterSuffixScan.getOutput();
        frame.masterSuffixLimit = null;
        Function lo = null;
        Function hi = null;
        try {
            lo = functionInstantiator.instantiate(limit.getLo(), input, executionContext);
            hi = limit.getHi() == null ? null : functionInstantiator.instantiate(limit.getHi(), input, executionContext);
            final MasterSuffixRows rows = new MasterSuffixRows(configuration.getSqlMaxNegativeLimit());
            final MasterSuffixLimitFunction count = new MasterSuffixLimitFunction(lo, hi, limit.getPosition(), rows);
            frame.masterSuffixRows = rows;
            return count;
        } catch (Throwable th) {
            Misc.free(lo, th);
            Misc.free(hi, th);
            throw th;
        }
    }

    /**
     * Builds the filter of a symbol pattern over the key set of its column, and over the residual of the other
     * conjuncts of the scan, if any. Returns null when the pattern does not compile to a symbol key-set provider.
     */
    @Nullable AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter instantiatePatternFilter(
            GenerationFrame frame,
            FunctionExpression pattern,
            @Nullable BoundExpression residual,
            OutputSchema input,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        Function provider = null;
        Function residualFilter = null;
        try {
            provider = positivePattern(frame, pattern, input, metadata, executionContext);
            if (!(provider instanceof SymbolKeySetProvider)) {
                Misc.free(provider);
                return null;
            }
            if (residual != null) {
                residualFilter = functionInstantiator.instantiate(residual, input, metadata, executionContext);
            }
            final FunctionExpression positive = MatchSymbolFunctionFactory.positivePattern(pattern);
            final int keyIndex = input.getColumnIndexById(((ColumnExpression) positive.argumentAt(0)).getColumnId());
            final AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter filter =
                    new AdaptiveSymbolPatternRecordCursorFactory.PreparedSymbolPatternFilter(provider, residualFilter,
                            MatchSymbolFunctionFactory.isNegatedPattern(pattern), keyIndex);
            provider = null;
            residualFilter = null;
            return filter;
        } catch (Throwable th) {
            Misc.free(provider, th);
            Misc.free(residualFilter, th);
            throw th;
        }
    }

    /**
     * Builds one clone of the symbol pattern filter per worker, in its shape, so that the filter donates its prepared
     * key set and its sub-query values to the clones. Returns null when the filter is thread-safe.
     */
    @Nullable ObjList<Function> instantiatePatternWorkers(
            GenerationFrame frame,
            FunctionExpression pattern,
            @Nullable BoundExpression residual,
            OutputSchema input,
            RecordMetadata metadata,
            Function filter,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int workerCount = ParallelWorkers.count(executionContext);
        if (workerCount <= 0 || filter.isThreadSafe()) {
            return null;
        }
        final ObjList<Function> workers = new ObjList<>(workerCount);
        functionInstantiator.beginWorkerClones();
        try {
            for (int i = 0; i < workerCount; i++) {
                workers.add(instantiatePatternFilter(frame, pattern, residual, input, metadata, executionContext));
            }
            return workers;
        } catch (Throwable th) {
            Misc.freeObjList(workers, th);
            throw th;
        } finally {
            functionInstantiator.endWorkerClones();
        }
    }

    /**
     * Fills the prepared filter's column set, its JIT filter where the prepared filter allows one, with the bind
     * variable memory the consumer reads them from, and its per-worker clones in the shape of its filter.
     */
    void prepareParallel(GenerationFrame frame, PreparedFilter target, RecordCursorFactory leaf, SqlExecutionContext executionContext)
            throws SqlException {
        final BoundExpression predicate = target.getPredicate();
        final OutputSchema input = target.getInput();
        final IntHashSet columns = new IntHashSet();
        collectColumnIndexes(predicate, input, columns);
        target.setColumns(columns);
        if (target.isJitAllowed() && tryCompileJit(frame, target, false, predicate, input, leaf.getMetadata(), true, executionContext)) {
            collectFoldedColumnIndexes(predicate, input, columns, false);
            target.setBindVarMemory(Vm.getCARWInstance(
                    configuration.getSqlJitBindVarsMemoryPageSize(),
                    configuration.getSqlJitBindVarsMemoryMaxPages(),
                    MemoryTag.NATIVE_JIT
            ));
        }
        final FunctionExpression pattern = target.getPattern();
        target.setWorkers(pattern == null
                ? ParallelWorkers.cloneFunction(functionInstantiator, predicate, input, leaf.getMetadata(), target.getFilter(),
                ParallelWorkers.count(executionContext), executionContext)
                : instantiatePatternWorkers(frame, pattern, target.getPatternResidual(), input, leaf.getMetadata(),
                target.getFilter(), executionContext));
        shareResidual(target);
    }

    void setEnableJitNullChecks(boolean value) {
        isJitNullChecksEnabled = value;
    }

    /**
     * Builds the parallel JIT filter over the predicate, which operator planning records as eligible for the JIT.
     * Returns null, leaving base and filter with the caller, when the JIT declines the predicate;
     * otherwise consumes them, including on failure. The limit count is borrowed.
     */
    @Nullable RecordCursorFactory tryGenerateJitFilter(
            GenerationFrame frame,
            RecordCursorFactory base,
            Function filter,
            IntHashSet columns,
            SqlExecutionContext executionContext,
            BoundExpression predicate,
            OutputSchema input,
            boolean isPreTouched,
            @Nullable BoundExpression limitCount
    ) throws SqlException {
        final PreparedFilter jit = frame.pushPreparedFilter();
        AsyncFilterFanOut fanOut = null;
        Function limit = null;
        final int limitPosition;
        final AsyncFilterResources resources;
        boolean isFilterOwnedByJit = false;
        Throwable primary = null;
        try {
            if (!tryCompileJit(frame, jit, true, predicate, input, base.getMetadata(), true, executionContext)) {
                return null;
            }
            LOG.debug().$("JIT enabled for (sub)query [fd=").$(executionContext.getRequestFd()).I$();
            jit.of(predicate, input, filter, true);
            isFilterOwnedByJit = true;
            collectFoldedColumnIndexes(predicate, input, columns, false);
            jit.setColumns(columns);
            if (limitCount != null) {
                fanOut = instantiateFanOut(frame, input, base.getMetadata(), executionContext);
                limit = instantiateLimit(frame, limitCount, input, executionContext);
                limitPosition = limitCount.getPosition();
            } else {
                limitPosition = 0;
            }
            jit.setWorkers(ParallelWorkers.cloneFunction(functionInstantiator, predicate, input, base.getMetadata(), filter,
                    ParallelWorkers.count(executionContext), executionContext));
            shareResidual(jit);
            resources = jit.adopt();
        } catch (Throwable th) {
            primary = th;
            Misc.free(fanOut, th);
            Misc.free(limit, th);
            if (!isFilterOwnedByJit) {
                Misc.free(filter, th);
            }
            Misc.free(base, th);
            throw th;
        } finally {
            frame.popPreparedFilter(primary);
        }
        return new AsyncJitFilteredRecordCursorFactory(
                executionContext.getCairoEngine(), configuration, executionContext.getMessageBus(),
                base, resources, reduceTaskFactory, limit, limitPosition,
                executionContext.getSharedQueryWorkerCount(), isPreTouched, fanOut
        );
    }
}
