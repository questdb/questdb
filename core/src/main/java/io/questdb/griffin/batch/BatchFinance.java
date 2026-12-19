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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.finance.FinanceUtils;
import io.questdb.griffin.engine.functions.finance.LevelTwoPriceArrayFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.ObjList;

final class BatchFinance {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == ScalarLowering.Operation.L2PRICE_ARRAY) {
            final FixedWidthKernel target = owner.argument(call.argumentAt(0), ColumnType.DOUBLE, input);
            final ArrayKernel sizes = owner.array(call.argumentAt(1), input);
            final ArrayKernel prices = owner.array(call.argumentAt(2), input);
            final int sizesPosition = call.getArgumentPosition(1);
            final int pricesPosition = call.getArgumentPosition(2);
            owner.onOpen((symbols, context) -> {
                if (BatchArrayOperand.dimensions(sizes) > 1 || BatchArrayOperand.dimensions(prices) > 1) {
                    throw SqlException.$(BatchArrayOperand.dimensions(sizes) > 1 ? sizesPosition : pricesPosition, "not a one-dimensional array");
                }
            });
            return row -> Double.doubleToRawLongBits(LevelTwoPriceArrayFunctionFactory.price(
                    target.getDouble(row), prices.array(row), sizes.array(row), sizesPosition, pricesPosition));
        }
        final ObjList<FixedWidthKernel> args = new ObjList<>(call.getArgumentCount());
        args.setPos(call.getArgumentCount());
        for (int i = 0; i < args.size(); i++) {
            args.setQuick(i, owner.argument(call.argumentAt(i), ColumnType.DOUBLE, input));
        }
        final FixedWidthKernel a = args.getQuick(0);
        final FixedWidthKernel b = args.getQuick(1);
        return switch (operation) {
            case MID_PRICE -> row -> Double.doubleToRawLongBits(FinanceUtils.mid(a.getDouble(row), b.getDouble(row)));
            case SPREAD -> row -> Double.doubleToRawLongBits(FinanceUtils.spread(a.getDouble(row), b.getDouble(row)));
            case SPREAD_BPS -> row -> Double.doubleToRawLongBits(FinanceUtils.spreadBps(a.getDouble(row), b.getDouble(row)));
            case WEIGHTED_MID_PRICE -> row -> Double.doubleToRawLongBits(FinanceUtils.weightedMid(
                    a.getDouble(row), b.getDouble(row), args.getQuick(2).getDouble(row), args.getQuick(3).getDouble(row)));
            case L2PRICE -> row -> Double.doubleToRawLongBits(levelTwoPrice(args, row));
            default -> throw new AssertionError(operation);
        };
    }

    private static double levelTwoPrice(ObjList<FixedWidthKernel> args, int row) {
        final double target = args.getQuick(0).getDouble(row);
        double totalSize = 0;
        // The scalar specializations for up to five levels start with the first product and preserve its signed zero.
        double totalPrice = (args.size() - 1) / 2 <= 5 ? -0.0 : 0.0;
        double remaining = target;
        for (int i = 1; i < args.size(); i += 2) {
            final double size = args.getQuick(i).getDouble(row);
            final double price = args.getQuick(i + 1).getDouble(row);
            totalSize += size;
            if (totalSize >= target) {
                return i == 1 ? price : (totalPrice + remaining * price) / target;
            }
            totalPrice += size * price;
            remaining -= size;
        }
        return Double.NaN;
    }
}
