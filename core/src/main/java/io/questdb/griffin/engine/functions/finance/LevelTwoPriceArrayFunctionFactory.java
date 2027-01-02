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

package io.questdb.griffin.engine.functions.finance;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FallibleFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class LevelTwoPriceArrayFunctionFactory implements FallibleFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        for (int i = 1; i < 3; i++) {
            final int dims = ColumnType.decodeWeakArrayDimensionality(args.getQuick(i).getDataType());
            if (dims > 0 && dims != 1) {
                throw SqlException.$(argPositions.getQuick(i), "not a one-dimensional array");
            }
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return "l2price(DD[]D[])";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        for (int i = 1; i < 3; i++) {
            final int dims = ColumnType.decodeWeakArrayDimensionality(args.getQuick(i).getType());
            if (dims > 0 && dims != 1) {
                throw SqlException.$(argPositions.getQuick(i), "not a one-dimensional array");
            }
        }
        return new LevelTwoPriceArrayFunction(
                args.getQuick(0),
                args.getQuick(1),
                argPositions.getQuick(1),
                args.getQuick(2),
                argPositions.getQuick(2)
        );
    }

    public static double price(double target, ArrayView prices, ArrayView sizes, int sizesPosition) {
        return price(target, prices, sizes, sizesPosition, sizesPosition);
    }

    public static double price(double target, ArrayView prices, ArrayView sizes, int sizesPosition, int pricesPosition) {
        if (prices.isNull() || sizes.isNull()) {
            return Double.NaN;
        }
        if (sizes.getDimCount() != 1) {
            throw CairoException.nonCritical().position(sizesPosition).put("not a one-dimensional array");
        }
        if (prices.getDimCount() != 1) {
            throw CairoException.nonCritical().position(pricesPosition).put("not a one-dimensional array");
        }
        final int count = prices.getDimLen(0);
        if (sizes.getDimLen(0) != count) {
            throw CairoException.nonCritical().position(sizesPosition).put("prices array length doesn't match sizes array length");
        }
        double totalSize = 0;
        double totalPrice = 0;
        double remaining = target;
        final int sizesStride = sizes.getStride(0);
        final int pricesStride = prices.getStride(0);
        for (int i = 0; i < count; i++) {
            final double size = sizes.getDouble(i * sizesStride);
            final double price = prices.getDouble(i * pricesStride);
            totalSize += size;
            if (totalSize >= target) {
                return i == 0 ? price : (totalPrice + remaining * price) / target;
            }
            totalPrice += size * price;
            remaining -= size;
        }
        return Double.NaN;
    }

    private static class LevelTwoPriceArrayFunction extends DoubleFunction implements TernaryFunction {
        private final Function pricesArg;
        private final int pricesArgPos;
        private final Function sizesArg;
        private final int sizesArgPos;
        private final Function targetArg;

        public LevelTwoPriceArrayFunction(Function targetArg, Function sizesArg, int sizesArgPos, Function pricesArg, int pricesArgPos) {
            this.targetArg = targetArg;
            this.sizesArgPos = sizesArgPos;
            this.sizesArg = sizesArg;
            this.pricesArg = pricesArg;
            this.pricesArgPos = pricesArgPos;
        }

        @Override
        public Function getCenter() {
            return sizesArg;
        }

        @Override
        public double getDouble(Record rec) {
            final double t = targetArg.getDouble(rec);
            final ArrayView pricesArr = pricesArg.getArray(rec);
            final ArrayView sizesArr = sizesArg.getArray(rec);
            return price(t, pricesArr, sizesArr, sizesArgPos, pricesArgPos);
        }

        @Override
        public Function getLeft() {
            return targetArg;
        }

        @Override
        public Function getRight() {
            return pricesArg;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            TernaryFunction.super.init(symbolTableSource, executionContext);
            if (ColumnType.decodeKnownArrayDimensionality(sizesArg.getType()) > 1) {
                throw SqlException.$(sizesArgPos, "not a one-dimensional array");
            }
            if (ColumnType.decodeKnownArrayDimensionality(pricesArg.getType()) > 1) {
                throw SqlException.$(pricesArgPos, "not a one-dimensional array");
            }
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("l2price(").val(targetArg).val(", ").val(sizesArg).val(", ").val(pricesArg).val(')');
        }
    }
}
