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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.FunctionFactoryDescriptor.replaceSignatureName;

/**
 * The negation of the delegate, a scalar boolean function. It declares every trait of the delegate's call that negation
 * keeps, and keeps the defaults of those that negation inverts: the match, membership or interval search the delegate
 * tests and the symbol keys it provides. A boolean is never NULL, so it propagates no NULL. A comparison has exactly two
 * arguments and reads both, so the hooks of variadic arguments and of discarded ones, see
 * {@link FunctionFactory#markDiscardedArguments}, do not apply.
 */
public class NegatingFunctionFactory implements FunctionFactory {
    private final FunctionFactory delegate;
    private final String signature;

    public NegatingFunctionFactory(String name, FunctionFactory delegate) throws SqlException {
        assert delegate.isBoolean() && !delegate.isGroupBy() && !delegate.isWindow() && !delegate.isCursor()
                : "only a scalar boolean function negates";
        this.signature = replaceSignatureName(name, delegate.getSignature());
        this.delegate = delegate;
    }

    /**
     * The negation of the delegate's simplification when the delegate folds the call to a boolean constant. A call the
     * delegate replaces with any other expression stays a call: its function negates the delegate's function, see
     * {@link #newInstance}, which evaluates the delegate's call over every argument {@link #bindCall} accepts.
     */
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression simplified = delegate.bindCall(position, args, argPositions, configuration, bindContext);
        if (simplified instanceof ConstantExpression constant && constant.getDataType() == ColumnType.BOOLEAN) {
            return bindContext.nextConstant().ofBoolean(!constant.getBooleanValue(), position);
        }
        return null;
    }

    @Override
    public Constness getConstness() {
        return delegate.getConstness();
    }

    @Override
    public Constness getConstness(@Transient ObjList<BoundExpression> args) {
        return delegate.getConstness(args);
    }

    @Override
    public int getExecutionRequirements() {
        return delegate.getExecutionRequirements();
    }

    /**
     * The negation of a comparison compares the same operands.
     */
    @Override
    public int getComparedTimestampIndex(int index) {
        return delegate.getComparedTimestampIndex(index);
    }

    @TestOnly
    public FunctionFactory getDelegate() {
        return delegate;
    }

    /**
     * The negation of the policy variant of the delegate, see {@link FunctionFactory#getPolicyVariant}.
     */
    @Override
    public FunctionFactory getPolicyVariant() throws SqlException {
        final FunctionFactory variant = delegate.getPolicyVariant();
        return variant == delegate ? this : new NegatingFunctionFactory(signature.substring(0, signature.indexOf('(')), variant);
    }

    /**
     * The value of the delegate's call, negated.
     */
    @Override
    public int getNegatedNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return delegate.getNullArgumentValue(args, argValues);
    }

    /**
     * The value of the negation of the delegate's call, see {@link FunctionFactory#getNegatedNullArgumentValue}.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return delegate.getNegatedNullArgumentValue(args, argValues);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return signature;
    }

    /**
     * The negation reads a SYMBOL as the delegate does: it is the delegate's function, negated.
     */
    @Override
    public SymbolRead getSymbolReadBound(@Transient ObjList<BoundExpression> args) {
        return delegate.getSymbolReadBound(args);
    }

    /**
     * The negation reads its arguments as the delegate does: {@code NOT (ts < x)} is {@code ts >= x}, and both read a
     * finer {@code x} rounded up.
     */
    @Override
    public TemporalReading getTemporalReading(int index) {
        return delegate.getTemporalReading(index);
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        return delegate.getTimestampPrecisionUse(firstArgument);
    }

    @Override
    public boolean isArgumentIgnoring() {
        return delegate.isArgumentIgnoring();
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    /**
     * The negation fails where the delegate's call fails: it is the delegate's function, negated.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return delegate.isFallible(args);
    }

    @Override
    public boolean isNonDeterministic() {
        return delegate.isNonDeterministic();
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
        Function function = delegate.newInstance(position, args, argPositions, configuration, sqlExecutionContext);
        if (function instanceof NegatableBooleanFunction) {
            NegatableBooleanFunction negatableFunction = (NegatableBooleanFunction) function;
            negatableFunction.setNegated();
            return negatableFunction;
        }
        if (function instanceof BooleanConstant) {
            return BooleanConstant.of(!function.getBool(null));
        }
        throw SqlException.$(position, "negating operation is not supported for result of function ").put(delegate.getSignature());
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        return ColumnType.BOOLEAN;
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

    @Override
    public void validateCursorColumn(int argIndex, int columnType, int position) throws SqlException {
        delegate.validateCursorColumn(argIndex, columnType, position);
    }
}
