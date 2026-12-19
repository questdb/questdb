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

import io.questdb.cairo.CairoConfiguration;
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
 * The description of a {@link BatchFilter}: its predicate over the input it reads, and what the build of the plan's
 * first execution found out as the plan was described, the filter's traits, the overloads its kernel selects and the
 * compiled filter of the predicate, which that build compiles and of whose native code the descriptor holds one
 * reference. Each execution builds
 * the filter of each driver from them: the kernel or the function of the predicate, and a compiled filter over the
 * plan's code with bindings of its own. The filters of the drivers of a segment list themselves by driver under
 * {@code sharedKeys}, and the filter of a driver after the first reads the symbol keys that the first driver's filter
 * matches, which the segment opens first, whichever the execution builds first; the drivers of a predicate that
 * compares with a scalar sub-query read the value that the first driver's loads, through the scalar results they share
 * under {@code sharedScalars}, see {@link ExecutionScope#shared}.
 */
final class FilterDescriptor extends OperatorDescriptor<BatchFilter> {
    private final BatchFilter.Config config;
    private final CairoConfiguration configuration;
    private final OutputSchema input;
    private final RecordMetadata metadata;
    private final BoundExpression predicate;
    private final @Nullable Handle<ObjList<BatchFilter>> sharedKeys;
    private final @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars;
    private @Nullable BatchCompiledFilter.Template jit;
    // compiles the predicate in the first build, null after it
    private @Nullable JitSource jitSource;

    /**
     * A filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the predicate over. With
     * {@code isGate}, the plan proves that the predicate has one value for the execution, which the filter evaluates
     * once when it opens. {@code lateColumns}: the input columns the filter reads to choose its rows, which its input
     * may read before its other columns, see {@link LateFilterSource}, or null. {@code sharedKeys} and
     * {@code sharedScalars}: the handles under which the filters of the drivers of a segment list themselves and share
     * their scalar copies, or null. {@code jitSource} compiles the predicate in the first build.
     */
    FilterDescriptor(CairoConfiguration configuration, BoundExpression predicate, boolean isGate, OutputSchema input, RecordMetadata metadata,
                     RecordMetadata rowMetadata, @Nullable Handle<ObjList<BatchFilter>> sharedKeys,
                     @Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars,
                     @Nullable IntHashSet lateColumns, JitSource jitSource) {
        super(null);
        // a gate ends its input, which no driver's copy does
        assert !isGate || sharedKeys == null && sharedScalars == null;
        this.jitSource = jitSource;
        this.sharedScalars = sharedScalars;
        this.configuration = configuration;
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
        this.sharedKeys = sharedKeys;
        this.config = new BatchFilter.Config(rowMetadata.getColumnCount(), isGate,
                SqlExecutionRequirements.requiresLiveWalProgress(predicate) || PlanRules.isParallelScalarPredicate(predicate),
                BatchOpen.canSuspend(predicate, null), lateColumns);
    }

    @Override
    public void close() {
        jit = Misc.free(jit);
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
            // a BOOLEAN column writes matching indexes directly; the compiled filter would copy them through a long scratch buffer
            if (jitSource != null && !(predicate instanceof ColumnExpression) && !kernel.hasBoundInputs()) {
                jit = jitSource.compile(predicate, input, metadata);
            }
            if (jit != null) {
                compiled = jit.newFilter(configuration);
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

    @Override
    void learn(BatchFilter first) {
        super.learn(first);
        jitSource = null;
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
     * Compiles the predicate of a filter as the plan is described, returning the compiled filter, which the caller owns,
     * or null when the predicate does not compile.
     */
    @FunctionalInterface
    interface JitSource {
        @Nullable BatchCompiledFilter.Template compile(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) throws SqlException;
    }
}
