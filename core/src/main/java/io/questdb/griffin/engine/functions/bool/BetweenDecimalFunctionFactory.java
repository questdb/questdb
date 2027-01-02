/*******************************************************************************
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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.NullRejectingFunctionFactory;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.decimal.Decimal256LoaderFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * {@code x BETWEEN a AND b} over DECIMAL values: whether x lies between the two bounds, both included, which it takes
 * in either order as BETWEEN takes timestamps, and false when any of the three is NULL. The values keep their own
 * scales, so the comparison is exact.
 */
public class BetweenDecimalFunctionFactory implements NullRejectingFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (args.getQuick(1) instanceof ConstantExpression lo && args.getQuick(2) instanceof ConstantExpression hi
                && (lo.isNull() || hi.isNull())) {
            return bindContext.nextConstant().ofBoolean(false, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "between(ΞΞΞ)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function value = Decimal256LoaderFunctionFactory.getInstance(args.getQuick(0));
        final Function from = Decimal256LoaderFunctionFactory.getInstance(args.getQuick(1));
        final Function to = Decimal256LoaderFunctionFactory.getInstance(args.getQuick(2));
        if (from.isConstant() && to.isConstant()) {
            final ConstFunc func = new ConstFunc(value);
            readConstant(from, func.lo);
            readConstant(to, func.hi);
            if (func.lo.isNull() || func.hi.isNull()) {
                Misc.free(from);
                Misc.free(to);
                Misc.free(func);
                return BooleanConstant.FALSE;
            }
            if (func.lo.compareTo(func.hi) > 0) {
                readConstant(to, func.lo);
                readConstant(from, func.hi);
            }
            Misc.free(from);
            Misc.free(to);
            return func;
        }
        return new Func(value, from, to);
    }

    private static void readConstant(Function constant, Decimal256 sink) {
        constant.getDecimal256(null, sink);
        if (!sink.isNull()) {
            sink.setScale(ColumnType.getDecimalScale(constant.getType()));
        }
    }

    private static class ConstFunc extends BooleanFunction implements UnaryFunction {
        private final Decimal256 hi = new Decimal256();
        private final Decimal256 lo = new Decimal256();
        private final Function value;
        private final Decimal256 valueDecimal = new Decimal256();
        private final int valueScale;

        private ConstFunc(Function value) {
            this.value = value;
            this.valueScale = ColumnType.getDecimalScale(value.getType());
        }

        @Override
        public Function getArg() {
            return value;
        }

        @Override
        public boolean getBool(Record rec) {
            value.getDecimal256(rec, valueDecimal);
            if (valueDecimal.isNull()) {
                return false;
            }
            valueDecimal.setScale(valueScale);
            return lo.compareTo(valueDecimal) <= 0 && valueDecimal.compareTo(hi) <= 0;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value).val(" between ").val(lo).val(" and ").val(hi);
        }
    }

    private static class Func extends BooleanFunction implements TernaryFunction {
        private final Function from;
        private final Decimal256 fromDecimal = new Decimal256();
        private final int fromScale;
        private final Function to;
        private final Decimal256 toDecimal = new Decimal256();
        private final int toScale;
        private final Function value;
        private final Decimal256 valueDecimal = new Decimal256();
        private final int valueScale;

        private Func(Function value, Function from, Function to) {
            this.value = value;
            this.valueScale = ColumnType.getDecimalScale(value.getType());
            this.from = from;
            this.fromScale = ColumnType.getDecimalScale(from.getType());
            this.to = to;
            this.toScale = ColumnType.getDecimalScale(to.getType());
        }

        @Override
        public boolean getBool(Record rec) {
            value.getDecimal256(rec, valueDecimal);
            from.getDecimal256(rec, fromDecimal);
            to.getDecimal256(rec, toDecimal);
            if (valueDecimal.isNull() || fromDecimal.isNull() || toDecimal.isNull()) {
                return false;
            }
            valueDecimal.setScale(valueScale);
            fromDecimal.setScale(fromScale);
            toDecimal.setScale(toScale);
            final boolean isAscending = fromDecimal.compareTo(toDecimal) <= 0;
            final Decimal256 lo = isAscending ? fromDecimal : toDecimal;
            final Decimal256 hi = isAscending ? toDecimal : fromDecimal;
            return lo.compareTo(valueDecimal) <= 0 && valueDecimal.compareTo(hi) <= 0;
        }

        @Override
        public Function getCenter() {
            return from;
        }

        @Override
        public Function getLeft() {
            return value;
        }

        @Override
        public Function getRight() {
            return to;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value).val(" between ").val(from).val(" and ").val(to);
        }
    }
}
