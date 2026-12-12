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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.FunctionFactoryDescriptor.replaceSignatureNameAndSwapArgs;

/**
 * The delegate, a scalar function of two arguments, called with its arguments in the opposite order. It declares every
 * trait of the delegate's call, an argument-indexed one for the other argument. It keeps the defaults of the traits that
 * speak of the call's first argument alone, which is the delegate's second: how it reads a SYMBOL, whether it provides
 * symbol keys, how it uses timestamp precision, and the match, membership or interval search of the first argument in
 * the others. A swapped call has exactly two arguments and reads both, so the hooks of variadic arguments and of
 * discarded ones, see {@link FunctionFactory#markDiscardedArguments}, do not apply.
 */
public class ArgSwappingFunctionFactory implements FunctionFactory {
    private final FunctionFactory delegate;
    private final String signature;

    public ArgSwappingFunctionFactory(String name, FunctionFactory delegate) throws SqlException {
        assert !delegate.isGroupBy() && !delegate.isWindow() && !delegate.isCursor()
                : "only a scalar function of two arguments swaps them";
        this.signature = replaceSignatureNameAndSwapArgs(name, delegate.getSignature());
        this.delegate = delegate;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        swapBoundArgs(args, argPositions);
        try {
            return delegate.bindCall(position, args, argPositions, configuration, bindContext);
        } finally {
            swapBoundArgs(args, argPositions);
        }
    }

    @Override
    public Constness getConstness() {
        return delegate.getConstness();
    }

    @Override
    public Constness getConstness(@Transient ObjList<BoundExpression> args) {
        swapBoundArgs(args);
        try {
            return delegate.getConstness(args);
        } finally {
            swapBoundArgs(args);
        }
    }

    @Override
    public int getExecutionRequirements() {
        return delegate.getExecutionRequirements();
    }

    /**
     * The argument the delegate compares the other argument with, swapped as the arguments are.
     */
    @Override
    public int getComparedTimestampIndex(int index) {
        final int compared = delegate.getComparedTimestampIndex(1 - index);
        return compared < 0 ? -1 : 1 - compared;
    }

    @TestOnly
    public FunctionFactory getDelegate() {
        return delegate;
    }

    /**
     * The policy variant of the delegate with its arguments swapped, see {@link FunctionFactory#getPolicyVariant}.
     */
    @Override
    public FunctionFactory getPolicyVariant() throws SqlException {
        final FunctionFactory variant = delegate.getPolicyVariant();
        return variant == delegate ? this : new ArgSwappingFunctionFactory(signature.substring(0, signature.indexOf('(')), variant);
    }

    /**
     * The value of the negation of the delegate's call over the arguments in the opposite order.
     */
    @Override
    public int getNegatedNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        swapBoundArgs(args);
        swapArgTypes(argValues);
        try {
            return delegate.getNegatedNullArgumentValue(args, argValues);
        } finally {
            swapBoundArgs(args);
            swapArgTypes(argValues);
        }
    }

    /**
     * The value of the delegate's call over the arguments in the opposite order.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        swapBoundArgs(args);
        swapArgTypes(argValues);
        try {
            return delegate.getNullArgumentValue(args, argValues);
        } finally {
            swapBoundArgs(args);
            swapArgTypes(argValues);
        }
    }

    @Override
    public int getResultType(IntList argTypes) {
        swapArgTypes(argTypes);
        final int type = delegate.getResultType(argTypes);
        swapArgTypes(argTypes);
        return type;
    }

    @Override
    public String getSignature() {
        return signature;
    }

    /**
     * The reading of the delegate's argument, swapped as the arguments are.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return delegate.getTemporalReading(1 - index);
    }

    @Override
    public boolean isArgumentIgnoring() {
        return delegate.isArgumentIgnoring();
    }

    @Override
    public boolean isBoolean() {
        return delegate.isBoolean();
    }

    @Override
    public boolean isCursorArgumentExecutedPerWorker() {
        return delegate.isCursorArgumentExecutedPerWorker();
    }

    @Override
    public boolean isNonDeterministic() {
        return delegate.isNonDeterministic();
    }

    /**
     * The call over swapped arguments is NULL wherever the delegate's call over them is.
     */
    @Override
    public boolean isNullPropagating() {
        return delegate.isNullPropagating();
    }

    @Override
    public boolean isRandom() {
        return delegate.isRandom();
    }

    @Override
    public boolean isRuntimeConstant() {
        return delegate.isRuntimeConstant();
    }

    @Override
    public boolean isStableWithinExecution() {
        return delegate.isStableWithinExecution();
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        swapArgs(args, argPositions);
        return delegate.newInstance(position, args, argPositions, configuration, sqlExecutionContext);
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        swapBoundArgs(args, argPositions);
        try {
            return delegate.resolveResultType(position, args, argPositions, configuration, bindContext);
        } finally {
            swapBoundArgs(args, argPositions);
        }
    }

    @Override
    public boolean supportImplicitCastCharToStr() {
        return delegate.supportImplicitCastCharToStr();
    }

    @Override
    public boolean supportsParallelism() {
        return delegate.supportsParallelism();
    }

    @Override
    public boolean supportsRandomAccess() {
        return delegate.supportsRandomAccess();
    }

    /**
     * Checks the sub-query the call takes as argument {@code argIndex} as the delegate checks the argument it takes
     * there, the other one.
     */
    @Override
    public void validateCursorColumn(int argIndex, int columnType, int position) throws SqlException {
        delegate.validateCursorColumn(1 - argIndex, columnType, position);
    }

    private static void swapBoundArgs(ObjList<BoundExpression> args) {
        final BoundExpression tmpArg = args.getQuick(0);
        args.setQuick(0, args.getQuick(1));
        args.setQuick(1, tmpArg);
    }

    private static void swapBoundArgs(ObjList<BoundExpression> args, IntList argPositions) {
        swapBoundArgs(args);
        final int tmpPosition = argPositions.getQuick(0);
        argPositions.setQuick(0, argPositions.getQuick(1));
        argPositions.setQuick(1, tmpPosition);
    }

    private static void swapArgs(ObjList<Function> args, IntList argPositions) {
        Function tmpArg = args.getQuick(0);
        args.setQuick(0, args.getQuick(1));
        args.setQuick(1, tmpArg);
        int tmpPosition = argPositions.getQuick(0);
        argPositions.setQuick(0, argPositions.getQuick(1));
        argPositions.setQuick(1, tmpPosition);
    }

    private static void swapArgTypes(IntList argTypes) {
        final int first = argTypes.getQuick(0);
        argTypes.setQuick(0, argTypes.getQuick(1));
        argTypes.setQuick(1, first);
    }
}
