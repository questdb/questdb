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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.decimal.Decimal128Function;
import io.questdb.griffin.engine.functions.decimal.Decimal256Function;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class CastStrToDecimalFunctionFactory implements FunctionFactory {
    private final boolean isLenient;

    public CastStrToDecimalFunctionFactory() {
        this(false);
    }

    private CastStrToDecimalFunctionFactory(boolean isLenient) {
        this.isLenient = isLenient;
    }

    /**
     * Create a new instance of a Function that can cast a string to a decimal.
     *
     * @param decimal    is a mutable instance that can be used to parse constant instances.
     * @param position   of the value in the query string
     * @param targetType of the final decimal
     * @param value      that will be used to retrieve the str
     * @return an instance of a function that will handle the parsing
     */
    public static Function newInstance(Decimal256 decimal, int position, int targetType, Function value) {
        return newInstance(decimal, position, targetType, value, false);
    }

    /**
     * {@link #newInstance(Decimal256, int, int, Function)} whose function, when {@code isLenient}, reads text that
     * spells no decimal as NULL rather than failing, as the cast an EXPIRE ROWS policy states does, see
     * {@link #getPolicyVariant()}. A constant converts here either way, and text that spells no decimal fails.
     */
    public static Function newInstance(Decimal256 decimal, int position, int targetType, Function value, boolean isLenient) {
        if (value.isConstant()) {
            return newConstantInstance(decimal, position, targetType, value);
        }
        final int tag = ColumnType.tagOf(targetType);
        return switch (tag) {
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 ->
                    new Func64(value, targetType, position, isLenient);
            case ColumnType.DECIMAL128 -> new Func128(value, targetType, position, isLenient);
            default -> new Func256(value, targetType, position, isLenient);
        };
    }

    /**
     * The factory whose function reads text that spells no decimal as NULL, which an EXPIRE ROWS policy binds, see
     * {@link FunctionFactory#getPolicyVariant}.
     */
    @Override
    public FunctionFactory getPolicyVariant() {
        return isLenient ? this : new CastStrToDecimalFunctionFactory(true);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ResultTypes.castTarget(argTypes);
    }

    @Override
    public String getSignature() {
        return "cast(Sξ)";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        Function value = args.getQuick(0);
        int argPosition = argPositions.getQuick(0);
        int targetType = args.getQuick(1).getType();
        if (value.isConstant()) {
            final Function result = newConstantInstance(sqlExecutionContext.getDecimal256(), argPosition, targetType, value);
            Misc.freeObjList(args);
            return result;
        }
        final Function result = newInstance(sqlExecutionContext.getDecimal256(), argPosition, targetType, value, isLenient);
        Misc.free(args.getQuick(1));
        return result;
    }

    private static ConstantFunction newConstantInstance(Decimal256 decimal, int position, int targetType, Function value) {
        final int targetPrecision = ColumnType.getDecimalPrecision(targetType);
        final int targetScale = ColumnType.getDecimalScale(targetType);

        CharSequence cs = value.getStrA(null);
        if (cs == null) {
            return DecimalUtil.createNullDecimalConstant(targetPrecision, targetScale);
        }

        try {
            decimal.ofString(cs, targetPrecision, targetScale);
        } catch (NumericException e) {
            throw ImplicitCastException.inconvertibleValue(cs, value.getType(), targetType).position(position);
        }
        // NaN and Infinity parse to null
        if (decimal.isNull()) {
            return DecimalUtil.createNullDecimalConstant(targetPrecision, targetScale);
        }
        return DecimalUtil.createDecimalConstant(decimal, targetPrecision, targetScale);
    }

    private static class Func128 extends Decimal128Function implements UnaryFunction {
        private final Function arg;
        private final boolean isLenient;
        private final int position;
        private final int precision;
        private final int scale;

        public Func128(Function value, int targetType, int position, boolean isLenient) {
            super(targetType);
            this.arg = value;
            this.isLenient = isLenient;
            this.position = position;
            this.precision = ColumnType.getDecimalPrecision(targetType);
            this.scale = ColumnType.getDecimalScale(targetType);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            CharSequence cs = this.arg.getStrA(rec);
            if (cs == null) {
                sink.ofRawNull();
                return;
            }
            try {
                sink.ofString(cs, precision, scale);
            } catch (NumericException e) {
                if (isLenient) {
                    sink.ofRawNull();
                    return;
                }
                throw ImplicitCastException.inconvertibleValue(cs, arg.getType(), type).position(position);
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val("::").val(ColumnType.nameOf(type));
        }
    }

    private static class Func256 extends Decimal256Function implements UnaryFunction {
        private final Function arg;
        private final boolean isLenient;
        private final int position;
        private final int precision;
        private final int scale;

        public Func256(Function value, int targetType, int position, boolean isLenient) {
            super(targetType);
            this.arg = value;
            this.isLenient = isLenient;
            this.position = position;
            this.precision = ColumnType.getDecimalPrecision(targetType);
            this.scale = ColumnType.getDecimalScale(targetType);
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            CharSequence cs = this.arg.getStrA(rec);
            if (cs == null) {
                sink.ofRawNull();
                return;
            }
            try {
                sink.ofString(cs, precision, scale);
            } catch (NumericException e) {
                if (isLenient) {
                    sink.ofRawNull();
                    return;
                }
                throw ImplicitCastException.inconvertibleValue(cs, arg.getType(), type).position(position);
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arg).val("::").val(ColumnType.nameOf(type));
        }
    }

    private static class Func64 extends AbstractCastToDecimal64Function {
        private final boolean isLenient;

        public Func64(Function value, int targetType, int position, boolean isLenient) {
            super(value, targetType, position);
            this.isLenient = isLenient;
        }

        protected boolean cast(Record rec) {
            CharSequence cs = this.arg.getStrA(rec);
            if (cs == null) {
                return false;
            }
            try {
                decimal.ofString(cs, precision, scale);
            } catch (NumericException e) {
                if (isLenient) {
                    return false;
                }
                throw ImplicitCastException.inconvertibleValue(cs, arg.getType(), type).position(position);
            }
            // NaN and Infinity parse to null
            return !decimal.isNull();
        }
    }
}
