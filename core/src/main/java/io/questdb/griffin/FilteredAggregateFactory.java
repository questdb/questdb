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

package io.questdb.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.FilteredGroupByFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public final class FilteredAggregateFactory implements FunctionFactory {
    private static final String PREFIX = "__filtered_";
    private final FunctionFactoryDescriptor base;
    private final String signature;

    public FilteredAggregateFactory(FunctionFactoryDescriptor base) {
        this.base = base;
        String original = base.getFactory().getSignature();
        this.signature = PREFIX + (original.endsWith("V)") ? original : original.substring(0, original.length() - 1) + "T)");
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int last = args.size() - 1;
        return base.getFactory().bindCall(
                position,
                stripLastOrNull(args, last),
                stripLastOrNull(argPositions, last),
                configuration,
                bindContext
        );
    }

    public FunctionFactoryDescriptor getBase() {
        return base;
    }

    public String getAggregateName() {
        return base.getName();
    }

    @Override
    public Constness getConstness() {
        return base.getFactory().getConstness();
    }

    @Override
    public Constness getConstness(@Transient ObjList<BoundExpression> args) {
        // FilteredGroupByFunction inherits BinaryFunction.isRuntimeConstant(), which is true only when
        // the wrapped aggregate is itself runtime constant (never constant) and the predicate is fixed.
        final int last = args.size() - 1;
        final ObjList<BoundExpression> innerArgs = stripLast(args, last);
        boolean isInnerAllConstant = true;
        boolean isInnerAllFixed = true;
        for (int i = 0; i < last; i++) {
            final int argFlags = innerArgs.getQuick(i).getFunctionFlags();
            isInnerAllConstant &= (argFlags & BoundExpression.CONSTANT) != 0;
            isInnerAllFixed &= (argFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
        }
        final int innerFlags = base.getFactory().getConstness(innerArgs).flagsOf(isInnerAllConstant, isInnerAllFixed);
        return (innerFlags & BoundExpression.RUNTIME_CONSTANT) != 0 ? Constness.RUNTIME_CONSTANT : Constness.ROW;
    }

    @Override
    public EmptyGroupValue getEmptyGroupValue() {
        return base.getFactory().getEmptyGroupValue();
    }

    @Override
    public EmptyInputResult getEmptyInputResult() {
        return base.getEmptyInputResult();
    }

    @Override
    public int getExecutionRequirements() {
        return base.getFactory().getExecutionRequirements();
    }

    @Override
    public int getGroupByFlags(@Transient ObjList<BoundExpression> args, BindCallContext bindContext) {
        final int last = args.size() - 1;
        final FunctionFactory delegate = base.getFactory();
        int flags = delegate.getGroupByFlags(stripLast(args, last), bindContext)
                & ~(BoundExpression.EARLY_EXIT | BoundExpression.SELF_CONTAINED_STATE | BoundExpression.BATCH_COMPUTATION);
        if (delegate.ignoresArgParallelism()
                && (args.getQuick(last).getFunctionFlags() & BoundExpression.NO_PARALLELISM) != 0) {
            flags |= BoundExpression.NO_PARALLELISM;
        }
        return flags;
    }

    @Override
    public OrderDependence getOrderDependence() {
        return base.getFactory().getOrderDependence();
    }

    @Override
    public int getResultType(IntList argTypes) {
        IntList types = new IntList(argTypes);
        types.setPos(types.size() - 1);
        return base.getFactory().getResultType(types);
    }

    @Override
    public int getSampleByFlags() {
        return base.getFactory().getSampleByFlags();
    }

    @Override
    public String getSignature() {
        return signature;
    }

    @Override
    public boolean ignoresArgParallelism() {
        return base.getFactory().ignoresArgParallelism();
    }

    @Override
    public boolean isGroupBy() {
        return true;
    }

    @Override
    public boolean isNonDeterministic() {
        return base.getFactory().isNonDeterministic();
    }

    @Override
    public boolean isRandom() {
        return base.getFactory().isRandom();
    }

    @Override
    public boolean isStableWithinExecution() {
        return base.getFactory().isStableWithinExecution();
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
        int last = args.size() - 1;
        Function predicate = args.getQuick(last);
        ObjList<Function> innerArgs = new ObjList<>(args);
        innerArgs.setPos(last);
        IntList positions = new IntList(argPositions);
        positions.setPos(last);
        GroupByFunction aggregate = (GroupByFunction) base.getFactory().newInstance(position, innerArgs, positions, configuration, context);
        return FilteredGroupByFunction.of(aggregate, predicate);
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int last = args.size() - 1;
        return base.getFactory().resolveResultType(
                position,
                stripLastOrNull(args, last),
                stripLastOrNull(argPositions, last),
                configuration,
                bindContext
        );
    }

    @Override
    public boolean supportsParallelism() {
        return base.getFactory().supportsParallelism();
    }

    @Override
    public boolean supportsRandomAccess() {
        return base.getFactory().supportsRandomAccess();
    }

    private static ObjList<BoundExpression> stripLast(ObjList<BoundExpression> args, int last) {
        final ObjList<BoundExpression> inner = new ObjList<>(last);
        for (int i = 0; i < last; i++) {
            inner.add(args.getQuick(i));
        }
        return inner;
    }

    private static @Nullable ObjList<BoundExpression> stripLastOrNull(ObjList<BoundExpression> args, int last) {
        return last == 0 ? null : stripLast(args, last);
    }

    private static @Nullable IntList stripLastOrNull(@Nullable IntList positions, int last) {
        if (last == 0 || positions == null) {
            return null;
        }
        final IntList inner = new IntList(last);
        for (int i = 0; i < last; i++) {
            inner.add(positions.getQuick(i));
        }
        return inner;
    }
}
