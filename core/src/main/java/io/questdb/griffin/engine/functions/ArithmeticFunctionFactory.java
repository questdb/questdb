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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;

/**
 * Declared by a factory of integer arithmetic whose built function computes one operation over its arguments, in their
 * order, and returns NULL when one is NULL, see {@link #isNullPropagating()}: answers, from a bound call alone, which
 * operation the call computes and, for a LONG result, the order its values keep until they wrap around, see
 * {@link #orderArgumentIndexBeforeWrap}. The order facts of a call, see {@link FunctionExpression#getOrderArgumentIndex},
 * never read it: integer arithmetic wraps around at the bounds of its type.
 */
public interface ArithmeticFunctionFactory extends FunctionFactory {

    /**
     * The factory of a bound call that declares this interface, null for any other expression.
     */
    static ArithmeticFunctionFactory of(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.getOverload() != null
                && call.getOverload().getFactory() instanceof ArithmeticFunctionFactory factory ? factory : null;
    }

    /**
     * The operation the call computes, null when its factory declares none.
     */
    static Operation operationOf(BoundExpression expression) {
        final ArithmeticFunctionFactory factory = of(expression);
        return factory != null ? factory.getArithmeticOperation() : null;
    }

    /**
     * The argument whose order the values of a call with a LONG result keep while they do not wrap around, -1 for
     * none: they never decrease as it grows while the other argument, an integer constant other than NULL, stays the
     * same. Adding a constant, subtracting one and multiplying by a positive one keep the order. A NULL argument gives
     * a NULL result, the smallest LONG, which keeps the order; an operation that reverses it, such as multiplying by a
     * negative constant, would move NULL from the least to the greatest value, so it keeps none. A value that passes
     * a bound of the type wraps around to the other, where the order breaks, so only a reader that knows its values
     * stay far inside the bounds may take it.
     */
    static int orderArgumentIndexBeforeWrap(FunctionExpression call) {
        final Operation operation = operationOf(call);
        if (operation == null || call.getDataType() != ColumnType.LONG || call.getArgumentCount() != 2) {
            return -1;
        }
        final boolean isLeftConstant = call.argumentAt(0) instanceof ConstantExpression;
        if (isLeftConstant == call.argumentAt(1) instanceof ConstantExpression) {
            return -1;
        }
        final int orderIndex = isLeftConstant ? 1 : 0;
        final ConstantExpression constant = (ConstantExpression) call.argumentAt(1 - orderIndex);
        final boolean isIntegerConstant = switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
        if (!isIntegerConstant || constant.isNull()) {
            return -1;
        }
        final long value = constant.getLongValue();
        return switch (operation) {
            case ADD -> orderIndex;
            case SUBTRACT -> isLeftConstant ? -1 : orderIndex;
            case MULTIPLY -> value > 0 ? orderIndex : -1;
            case NEGATE -> -1;
        };
    }

    /**
     * The operation the built function computes.
     */
    Operation getArithmeticOperation();

    @Override
    default boolean isNullPropagating() {
        return true;
    }

    /**
     * An arithmetic operation: the negation of one argument, or an operation over two, the left one first.
     */
    enum Operation {
        ADD, SUBTRACT, MULTIPLY, NEGATE
    }
}
