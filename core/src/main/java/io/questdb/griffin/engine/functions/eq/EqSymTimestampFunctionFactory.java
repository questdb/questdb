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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.EqualityFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.BitSet;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * Equality operator between symbol and timestamp. Typically, it does not make sense
 * to compare these types, but rare cases when symbol acts as a string, for example:
 * <p>
 * where timestamp = '2021-09-01'::symbol
 * <p>
 * in fact, this is the only comparison that is supported. The symbol reads by the rule every comparison reads text by,
 * see {@link ComparedInstant#ofText}, at the precision of the TIMESTAMP or DATE operand, so the text a timestamp casts
 * to a symbol, its epoch number in its own unit, equals it again, and equals the operand value it spells exactly: an
 * instant between two values of the operand's precision equals none of them.
 */
public class EqSymTimestampFunctionFactory implements EqualityFunctionFactory {

    public static final int BITSET_OPTIMISATION_THRESHOLD = 1048576;
    private static final FiberLocal<ComparedInstant> TL_INSTANT = new FiberLocal<>(ComparedInstant::new);
    private final boolean isLenient;

    public EqSymTimestampFunctionFactory() {
        this(false);
    }

    private EqSymTimestampFunctionFactory(boolean isLenient) {
        this.isLenient = isLenient;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (!isLenient && args.getQuick(0) instanceof ConstantExpression symConst) {
            final int operandType = args.getQuick(1).getDataType();
            final TimestampDriver operandDriver = ComparedInstant.getDriver(operandType);
            final CharSequence value = symConst.getStr();
            final ComparedInstant instant = TL_INSTANT.get();
            try {
                instant.ofText(operandDriver, value);
                instant.getCeil(operandDriver);
                instant.getFloor(operandDriver);
            } catch (NumericException | ImplicitCastException e) {
                throw ImplicitCastException.inconvertibleValue(value, ColumnType.SYMBOL, operandType);
            }
        }
        return null;
    }

    @Override
    public short getComparedType() {
        return ColumnType.TIMESTAMP;
    }

    /**
     * The factory whose functions read a symbol that spells no timestamp as NULL, which an EXPIRE ROWS policy binds,
     * see {@link FunctionFactory#getPolicyVariant}. It reads any other symbol as this factory's functions do.
     */
    @Override
    public FunctionFactory getPolicyVariant() {
        return isLenient ? this : new EqSymTimestampFunctionFactory(true);
    }

    @Override
    public String getSignature() {
        return "=(KN)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    /**
     * A symbol that is not constant may spell no instant, which fails the call unless it is the policy variant, see
     * {@link SymbolInstant}; {@link #bindCall} reads a constant symbol. Unlike text read when the cursor opens, see
     * {@link FunctionFactory#isFallible}, the call reads a runtime-constant symbol on each row it reads.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return !isLenient && !(args.getQuick(0) instanceof ConstantExpression);
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {

        Function symbolFunc = args.getQuick(0);
        Function timestampFunc = args.getQuick(1);
        final SymbolInstant symbol = new SymbolInstant(timestampFunc.getType(), isLenient);

        if (symbolFunc.isConstant()) {
            symbol.read(symbolFunc.getSymbol(null));
            if (timestampFunc.isConstant()) {
                final boolean isEqual = symbol.isEqual(symbol.operandValue(timestampFunc, null));
                Misc.freeObjList(args);
                return isEqual ? BooleanConstant.TRUE : BooleanConstant.FALSE;
            }
            return new ConstSymbolVarTimestampFunction(symbolFunc, timestampFunc, symbol);
        }

        if (timestampFunc.isRuntimeConstant() && !symbolFunc.isNonDeterministic()) {
            return new VarSymbolRuntimeConstTimestampFunction(symbolFunc, timestampFunc, symbol);
        }

        if (timestampFunc.isConstant() && !symbolFunc.isNonDeterministic()) {
            return new VarSymbolConstTimestampFunction(symbolFunc, timestampFunc, symbol.operandValue(timestampFunc, null), symbol);
        }

        return new VarSymbolVarTimestampFunction(symbolFunc, timestampFunc, symbol);
    }

    private static class ConstSymbolVarTimestampFunction extends AbstractEqBinaryFunction {
        private final SymbolInstant symbol;

        public ConstSymbolVarTimestampFunction(Function symbolFunc, Function timestampFunc, SymbolInstant symbol) {
            super(symbolFunc, timestampFunc);
            this.symbol = symbol;
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != symbol.isEqual(symbol.operandValue(right, rec));
        }
    }

    /**
     * The instant a symbol spells for the equality with a TIMESTAMP or DATE operand: from the first value of the
     * operand's precision not before it to the last one not after it, or no value for an instant between two. A
     * symbol that spells no instant the operand can hold fails, or, as a policy variant reads it, reads as NULL, which
     * the flyweight {@link NumericException} reports without allocating.
     */
    private static final class SymbolInstant {
        private final ComparedInstant instant = new ComparedInstant();
        private final boolean isDate;
        private final boolean isLenient;
        private final TimestampDriver operandDriver;
        private final int operandType;
        private long ceil;
        private long floor;

        private SymbolInstant(int operandType, boolean isLenient) {
            this.operandType = operandType;
            this.isLenient = isLenient;
            this.isDate = operandType == ColumnType.DATE;
            this.operandDriver = ComparedInstant.getDriver(operandType);
        }

        private boolean isEqual(long value) {
            return ceil <= value && value <= floor;
        }

        /**
         * The value of the operand at its own precision, which the instant is read at.
         */
        private long operandValue(Function operand, Record rec) {
            return isDate ? operand.getDate(rec) : operand.getTimestamp(rec);
        }

        private void read(CharSequence value) {
            try {
                instant.ofText(operandDriver, value);
                ceil = instant.getCeil(operandDriver);
                floor = instant.getFloor(operandDriver);
                if (ceil != floor) {
                    ceil = Long.MAX_VALUE;
                    floor = Long.MIN_VALUE;
                }
            } catch (NumericException | ImplicitCastException e) {
                if (!isLenient) {
                    throw ImplicitCastException.inconvertibleValue(value, ColumnType.SYMBOL, operandType);
                }
                ceil = floor = Numbers.LONG_NULL;
            }
        }
    }

    private static class VarSymbolConstTimestampFunction extends AbstractEqBinaryFunction {
        private final BitSet hits;
        private final BitSet misses;
        private final SymbolInstant symbol;
        private final long timestampConstant;

        public VarSymbolConstTimestampFunction(Function symbolFunc, Function timestampFunc, long timestampConstant, SymbolInstant symbol) {
            super(symbolFunc, timestampFunc);
            this.timestampConstant = timestampConstant;
            this.hits = new BitSet();
            this.misses = new BitSet();
            this.symbol = symbol;
        }

        @Override
        public void clear() {
            super.clear();
            hits.clear();
            misses.clear();
        }

        @Override
        public boolean getBool(Record rec) {
            int id = left.getInt(rec);
            if (id >= 0 && id < BITSET_OPTIMISATION_THRESHOLD) {
                if (hits.get(id)) {
                    return true;
                }

                if (misses.get(id)) {
                    return false;
                }
            }

            symbol.read(left.getSymbol(rec));
            boolean result = negated != symbol.isEqual(timestampConstant);
            if (id >= 0 && id < BITSET_OPTIMISATION_THRESHOLD) {
                if (result) {
                    hits.set(id);
                } else {
                    misses.set(id);
                }
            }

            return result;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            clear();
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }

    private static class VarSymbolRuntimeConstTimestampFunction extends AbstractEqBinaryFunction {
        private final SymbolInstant symbol;
        private VarSymbolConstTimestampFunction innerFunc;

        public VarSymbolRuntimeConstTimestampFunction(Function symbolFunc, Function timestampFunc, SymbolInstant symbol) {
            super(symbolFunc, timestampFunc);
            this.symbol = symbol;
        }

        @Override
        public boolean getBool(Record rec) {
            return this.innerFunc.getBool(rec);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);

            this.innerFunc = new VarSymbolConstTimestampFunction(left, right, symbol.operandValue(right, null), symbol);
            if (negated) {
                innerFunc.setNegated();
            }
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }

    private static class VarSymbolVarTimestampFunction extends AbstractEqBinaryFunction {
        private final SymbolInstant symbol;

        public VarSymbolVarTimestampFunction(Function symbolFunc, Function timestampFunc, SymbolInstant symbol) {
            super(symbolFunc, timestampFunc);
            this.symbol = symbol;
        }

        @Override
        public boolean getBool(Record rec) {
            symbol.read(left.getSymbol(rec));
            return negated != symbol.isEqual(symbol.operandValue(right, rec));
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }
}
