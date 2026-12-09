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

public class ArgSwappingFunctionFactory implements FunctionFactory {
    private final FunctionFactory delegate;
    private final String signature;

    public ArgSwappingFunctionFactory(String name, FunctionFactory delegate) throws SqlException {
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
    public boolean isConstructionDeferrable(int position, @Transient ObjList<Function> args, @Transient IntList argPositions, CairoConfiguration configuration) throws SqlException {
        swapArgs(args, argPositions);
        try {
            return delegate.isConstructionDeferrable(position, args, argPositions, configuration);
        } finally {
            swapArgs(args, argPositions);
        }
    }

    /**
     * The call over swapped arguments is NULL wherever the delegate's call over them is.
     */
    @Override
    public boolean isNonDeterministic() {
        return delegate.isNonDeterministic();
    }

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

    private static void swapBoundArgs(ObjList<BoundExpression> args, IntList argPositions) {
        final BoundExpression tmpArg = args.getQuick(0);
        args.setQuick(0, args.getQuick(1));
        args.setQuick(1, tmpArg);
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
