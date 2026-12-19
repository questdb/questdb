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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionResources;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * A filter that applies only in the executions its guard is false in. The optimiser filters an input of a join by a
 * conjunct that also filters the joined rows, when dropping the input rows early may turn joined rows into rows the
 * join NULL-extends: the guard is the conjunct over such a row, whose columns are all NULL, so the joined rows hold
 * none of those rows exactly when the guard is false. The guard reads no column; an execution in which it is true, or
 * fails, passes every input row and leaves the conjunct over the joined rows to filter them, or to fail where it reads
 * one.
 * <p>
 * The cache does not register the factory, so SQL cannot call it, see {@link #DESCRIPTOR}.
 */
public final class GuardedFilterFunctionFactory implements FunctionFactory {
    public static final FunctionFactoryDescriptor DESCRIPTOR = describe(new GuardedFilterFunctionFactory());

    private GuardedFilterFunctionFactory() {
    }

    /**
     * The filter of the guarded filter {@code call}.
     */
    public static BoundExpression filterOf(FunctionExpression call) {
        return call.argumentAt(1);
    }

    /**
     * The guard of the guarded filter {@code call}.
     */
    public static BoundExpression guardOf(FunctionExpression call) {
        return call.argumentAt(0);
    }

    /**
     * Whether the expression is a guarded filter.
     */
    public static boolean isGuardedFilter(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.getOverload() == DESCRIPTOR;
    }

    /**
     * Evaluates the guard, which reads no column, for the execution and returns whether it is false, so that the filter
     * applies. A guard that fails on a value does not fail the execution, which may read no row the conjunct fails on,
     * nor does one that runs out of memory, as the query memory limit stops it: the execution may never need what the
     * guard tried to allocate, and it reads every row unfiltered instead. A critical error, and one that stops the
     * execution, as an interruption, a cancellation or a denied permission, propagates.
     */
    public static boolean isFilterApplied(Function guard, SqlExecutionContext executionContext) throws SqlException {
        final SqlExecutionResources resources = executionContext.getExecutionResources();
        final int resourceMark = resources != null ? resources.resourceCount() : 0;
        boolean isPending = false;
        Throwable primary = null;
        try {
            guard.init(null, executionContext);
            return !guard.getBool(null);
        } catch (QueryPendingException e) {
            isPending = true;
            throw e;
        } catch (CairoException e) {
            if (e.isCritical() || e.isInterruption() || e.isCancellation() || e.isAuthorizationError()) {
                primary = e;
                throw e;
            }
            return false;
        } catch (ImplicitCastException | SqlException | UnsupportedOperationException e) {
            return false;
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            if (!isPending) {
                Throwable failure = Function.cursorClosed(primary, guard);
                if (resources != null) {
                    failure = resources.releaseFrom(resourceMark, failure);
                }
                if (primary == null) {
                    CairoException.rethrowCleanupFailure(failure);
                }
            }
        }
    }

    /**
     * The filter passes a row its guard is true for, see {@link NullValue#or}.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.or(argValues.getQuick(0), argValues.getQuick(1));
    }

    @Override
    public String getSignature() {
        return "guarded_filter(TT)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function guard = args.getQuick(0);
        final Function filter = args.getQuick(1);
        if (guard.isConstant() && filter.isConstant()) {
            // The instantiator folds a constant function by reading it without init(), which would skip the guard.
            final boolean isPassing = !isFilterApplied(guard, sqlExecutionContext) || filter.getBool(null);
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return BooleanConstant.of(isPassing);
        }
        return new GuardedFilterFunction(guard, filter);
    }

    static FunctionFactoryDescriptor describe(FunctionFactory factory) {
        try {
            return new FunctionFactoryDescriptor(factory);
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final class GuardedFilterFunction extends BooleanFunction implements BinaryFunction {
        private final Function filter;
        private final Function guard;
        private boolean isFilterApplied;

        private GuardedFilterFunction(Function guard, Function filter) {
            this.guard = guard;
            this.filter = filter;
        }

        @Override
        public boolean getBool(Record rec) {
            return !isFilterApplied || filter.getBool(rec);
        }

        @Override
        public Function getLeft() {
            return guard;
        }

        @Override
        public Function getRight() {
            return filter;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            isFilterApplied = isFilterApplied(guard, executionContext);
            filter.init(symbolTableSource, executionContext);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val('(').val(filter).val(" unless ").val(guard).val(')');
        }
    }
}
