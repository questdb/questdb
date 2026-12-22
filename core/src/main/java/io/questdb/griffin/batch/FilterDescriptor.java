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
 * The description of a {@link BatchFilter}: its predicate over the input it reads, how the filter evaluates it, and the
 * compiled filter the plan runs it through, if any. Each execution builds the filter of each driver from them: the
 * kernel or the function of the predicate, and a compiled filter over the plan's code with bindings of its own. The
 * filters of the drivers of a segment share what one of them computes, see {@link DriverReads}.
 * <p>
 * The planner lowers the predicate as it constructs the descriptor, see {@link ExecutionScope#planPredicate}, and
 * compiles the filter of a predicate that lowers to kernels alone, see {@link ExecutionScope#compileFilter}: every
 * build, of any execution on any thread, builds its filter from the same code. The descriptor holds one reference on
 * that code until it closes.
 */
final class FilterDescriptor extends OperatorDescriptor<BatchFilter> {
    private final BatchFilter.Config config;
    private final DriverReads driverReads;
    private final OutputSchema input;
    // the compiled filter of the predicate, or null where the filter evaluates its kernel or its function alone
    private final @Nullable BatchCompiledFilter.Template jit;
    private final RecordMetadata metadata;
    private final BoundExpression predicate;

    private FilterDescriptor(ExpressionPlanData planData, BatchTraits traits, BatchFilter.Config config, BoundExpression predicate, OutputSchema input,
                             RecordMetadata metadata, @Nullable BatchCompiledFilter.Template jit, DriverReads driverReads) {
        super(planData, traits);
        this.config = config;
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
        this.jit = jit;
        this.driverReads = driverReads;
    }

    /**
     * A filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the predicate over, which
     * the planner lowers in {@code scope}. With {@code isGate}, the plan proves that the predicate has one value for the
     * execution, which the filter evaluates once when it opens. {@code isJitAllowed}: the plan may run the predicate
     * through a compiled filter.
     */
    static FilterDescriptor of(BoundExpression predicate, boolean isGate, boolean isJitAllowed, OutputSchema input, RecordMetadata metadata,
                               RecordMetadata rowMetadata, DriverReads driverReads, ExecutionScope scope) throws SqlException {
        // a gate ends its input, which no driver's copy does
        assert !isGate || driverReads.sharedKeys == null && driverReads.sharedScalars == null;
        final BatchFilter.Config config = new BatchFilter.Config(rowMetadata.getColumnCount(), isGate,
                SqlExecutionRequirements.requiresLiveWalProgress(predicate), BatchOpen.canSuspend(predicate, null), driverReads.lateColumns);
        final ExpressionPlanData planData = new ExpressionPlanData();
        // a gate evaluates the function of its predicate once, and a predicate that waits evaluates through its function
        // row by row, which reads no row ahead
        if (isGate || config.waitsForWal()) {
            return new FilterDescriptor(planData, BatchFilter.traits(isGate, false), config, predicate, input, metadata, null, driverReads);
        }
        final BatchExpression.Facts facts = scope.planPredicate(planData, predicate, input, metadata);
        // a BOOLEAN column writes matching indexes directly; the compiled filter would copy them through a long scratch
        // buffer, and a kernel that reads the value of a function row by row evaluates the predicate itself
        final BatchCompiledFilter.Template jit = isJitAllowed && !(predicate instanceof ColumnExpression) && !facts.hasBoundInputs()
                ? scope.compileFilter(predicate, input, metadata) : null;
        try {
            return new FilterDescriptor(planData, BatchFilter.traits(false, BatchFilter.canReadAhead(predicate.getFunctionFlags(), facts.canReadAhead())),
                    config, predicate, input, metadata, jit, driverReads);
        } catch (Throwable th) {
            Misc.free(jit, th);
            throw th;
        }
    }

    @Override
    public void close() {
        Misc.free(jit);
    }

    /**
     * The input columns the filter reads to choose its rows, which its input may read before its other columns, or null.
     */
    @Nullable IntHashSet getLateColumns() {
        return config.lateColumns();
    }

    /**
     * Whether the predicate can wait for WAL progress, so that the filter evaluates no row its consumer does not read.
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
            if (jit != null) {
                compiled = jit.newFilter(context.getCairoEngine().getConfiguration());
            }
            final BatchFilter filter = new BatchFilter(config, kernel, compiled);
            if (driverReads.sharedKeys != null) {
                shareSymbolKeys(scope.shared(driverReads.sharedKeys, ObjList::new), driver, filter);
            }
            return filter;
        } catch (Throwable th) {
            Misc.free(compiled, th);
            Misc.free(kernel, th);
            throw th;
        }
    }

    /**
     * The scalar results the filters of the drivers of a segment share, as the build of driver {@code driver} shares
     * them.
     */
    @Override
    ExpressionPlanData.@Nullable ScalarCopies scalarCopies(ExecutionScope scope, int driver) throws SqlException {
        if (driverReads.sharedScalars == null) {
            return null;
        }
        return new ExpressionPlanData.ScalarCopies(scope.shared(driverReads.sharedScalars, ExpressionPlanData.ScalarResults::new), driver);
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
     * What the filter of a driver of a segment reads besides its rows. The filters of the drivers list themselves by
     * driver under {@code sharedKeys}, and the filter of a driver after the first reads the symbol keys that the first
     * driver's filter matches, which the segment opens first, whichever the execution builds first; the drivers of a
     * predicate that reads scalar sub-queries read the values that the first driver's loads, through the scalar
     * results they share under {@code sharedScalars}, see {@link ExecutionScope#shared}. {@code lateColumns} are the
     * input columns the filter reads to choose its rows, which its input may read before its other columns, see
     * {@link LateFilterSource}. Each is null where the filter shares or defers nothing.
     */
    record DriverReads(
            @Nullable Handle<ObjList<BatchFilter>> sharedKeys,
            @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars,
            @Nullable IntHashSet lateColumns
    ) {
        static final DriverReads NONE = new DriverReads(null, null, null);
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
