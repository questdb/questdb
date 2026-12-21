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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchFilter}: its predicate over the input it reads, how the filter evaluates it and
 * whether the plan may run it through a compiled filter. Each execution builds the filter of each driver from them: the
 * kernel or the function of the predicate, and a compiled filter over the plan's code with bindings of its own. The
 * filters of the drivers of a segment list themselves by driver under {@code sharedKeys}, and the filter of a driver
 * after the first reads the symbol keys that the first driver's filter matches, which the segment opens first,
 * whichever the execution builds first; the drivers of a predicate that compares with a scalar sub-query read the value
 * that the first driver's loads, through the scalar results they share under {@code sharedScalars}, see
 * {@link ExecutionScope#shared}.
 * <p>
 * The compiled filter of the predicate is a cache of the descriptor: the first build that lowers the predicate to
 * kernels alone compiles it, see {@link ExecutionScope#compileFilter}, and every later build, of any execution on any
 * thread, builds its filter from the same code. The descriptor holds one reference on that code until it closes.
 */
final class FilterDescriptor extends OperatorDescriptor<BatchFilter> {
    private final BatchFilter.Config config;
    private final OutputSchema input;
    // the plan may run the predicate through a compiled filter, see #compiledFilter
    private final boolean isJitAllowed;
    private final RecordMetadata metadata;
    private final BoundExpression predicate;
    private final @Nullable Handle<ObjList<BatchFilter>> sharedKeys;
    private final @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars;
    // guarded by this: the compiled filter of the predicate once a build resolved it, null when it does not compile
    private @Nullable BatchCompiledFilter.Template jit;
    private boolean isJitResolved;

    /**
     * A filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the predicate over. With
     * {@code isGate}, the plan proves that the predicate has one value for the execution, which the filter evaluates
     * once when it opens. {@code isJitAllowed}: the plan may run the predicate through a compiled filter.
     * {@code lateColumns}: the input columns the filter reads to choose its rows, which its input may read before its
     * other columns, see {@link LateFilterSource}, or null. {@code sharedKeys} and {@code sharedScalars}: the handles
     * under which the filters of the drivers of a segment list themselves and share their scalar copies, or null.
     */
    FilterDescriptor(BoundExpression predicate, boolean isGate, boolean isJitAllowed, OutputSchema input, RecordMetadata metadata,
                     RecordMetadata rowMetadata, @Nullable Handle<ObjList<BatchFilter>> sharedKeys,
                     @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars, @Nullable IntHashSet lateColumns) {
        super(null);
        // a gate ends its input, which no driver's copy does
        assert !isGate || sharedKeys == null && sharedScalars == null;
        this.sharedScalars = sharedScalars;
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
        this.sharedKeys = sharedKeys;
        // a BOOLEAN column writes matching indexes directly; the compiled filter would copy them through a long scratch buffer
        this.isJitAllowed = isJitAllowed && !(predicate instanceof ColumnExpression);
        this.config = new BatchFilter.Config(rowMetadata.getColumnCount(), isGate,
                SqlExecutionRequirements.requiresLiveWalProgress(predicate) || PlanRules.isParallelScalarPredicate(predicate),
                BatchOpen.canSuspend(predicate, null), lateColumns);
    }

    @Override
    public synchronized void close() {
        jit = Misc.free(jit);
        isJitResolved = true;
    }

    /**
     * The input columns the filter reads to choose its rows, which its input may read before its other columns, or null.
     */
    @Nullable IntHashSet getLateColumns() {
        return config.lateColumns();
    }

    /**
     * Whether the predicate waits for WAL progress or for the value of a sub-query that another driver loads, so that
     * the filter evaluates no row its consumer does not read.
     */
    boolean waitsForWal() {
        return config.waitsForWal();
    }

    /**
     * A gate evaluates the function of its predicate once, and a predicate that waits evaluates through its function row
     * by row, from the arguments it saved; any other predicate evaluates through its kernel and, where the plan compiled
     * it, its compiled filter.
     */
    @Override
    BatchFilter build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        if (config.isGate() || config.waitsForWal()) {
            final ObjList<MemoizerFunction> saved = config.waitsForWal() ? new ObjList<>() : null;
            final Function function = config.isGate() ? BatchExpression.recordFunction(predicate, new OutputSchema(), null, instantiator, context, saved)
                    : BatchExpression.recordFunction(predicate, input, metadata, instantiator, context, saved);
            try {
                return new BatchFilter(config, function, config.isGate() ? null : saved);
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
        }
        final BatchExpression kernel = BatchExpression.compilePredicate(predicate, input, metadata, instantiator, context);
        BatchCompiledFilter compiled = null;
        try {
            // a kernel that reads the value of a function row by row evaluates the predicate itself
            final BatchCompiledFilter.Template template = isJitAllowed && !kernel.hasBoundInputs() ? compiledFilter(scope) : null;
            if (template != null) {
                compiled = template.newFilter(context.getCairoEngine().getConfiguration());
            }
            final BatchFilter filter = new BatchFilter(config, kernel, compiled);
            if (sharedKeys != null) {
                shareSymbolKeys(scope.shared(sharedKeys, ObjList::new), driver, filter);
            }
            return filter;
        } catch (Throwable th) {
            Misc.free(compiled, th);
            Misc.free(kernel, th);
            throw th;
        }
    }

    /**
     * The compiled filter of the predicate, which the first build that asks compiles in the scope it builds in, or null
     * when the predicate does not compile; builds on several threads compile it once.
     */
    private synchronized @Nullable BatchCompiledFilter.Template compiledFilter(ExecutionScope scope) throws SqlException {
        if (!isJitResolved) {
            jit = scope.compileFilter(predicate, input, metadata);
            isJitResolved = true;
        }
        return jit;
    }

    /**
     * The scalar results the filters of the drivers of a segment share, as the build of driver {@code driver} shares
     * them.
     */
    @Override
    ExpressionPlanData.@Nullable ScalarCopies scalarCopies(ExecutionScope scope, int driver) throws SqlException {
        if (sharedScalars == null) {
            return null;
        }
        return new ExpressionPlanData.ScalarCopies(scope.shared(sharedScalars, ExpressionPlanData.ScalarResults::new), driver);
    }

    /**
     * Lists {@code filter}, the filter of driver {@code driver}, in {@code filters}, by driver, and lets the filters of
     * the drivers after the first read the symbol keys of the first driver's, the one the segment opens first and keeps
     * when it runs on one driver: the later of the two that the execution builds pairs them.
     */
    private static void shareSymbolKeys(ObjList<BatchFilter> filters, int driver, BatchFilter filter) {
        filters.extendAndSet(driver, filter);
        final BatchFilter first = filters.getQuick(0);
        if (driver > 0) {
            if (first != null) {
                filter.shareSymbolKeysFrom(first);
            }
        } else {
            for (int i = 1, n = filters.size(); i < n; i++) {
                final BatchFilter copy = filters.getQuick(i);
                if (copy != null) {
                    copy.shareSymbolKeysFrom(filter);
                }
            }
        }
    }

    /**
     * The compiled filter of {@code predicate} over rows of {@code metadata}, whose leading columns {@code input}
     * describes, which the caller owns, or null when the predicate does not compile, see {@link CompiledPredicates}.
     */
    @FunctionalInterface
    interface JitSource {
        @Nullable BatchCompiledFilter.Template compile(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) throws SqlException;
    }
}
