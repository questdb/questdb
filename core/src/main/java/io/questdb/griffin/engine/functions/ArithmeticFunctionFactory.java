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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.Numbers;

/**
 * Declared by a factory of integer arithmetic whose built function computes one operation over its arguments, in their
 * order, and returns NULL when one is NULL: answers, from a bound call alone, which operation the call computes and,
 * for a LONG result, the order its values keep, see {@link #orderArgumentIndex}.
 */
public interface ArithmeticFunctionFactory {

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
     * The argument whose order the values of a call with a LONG result keep, -1 for none: they never decrease as it
     * grows while the other argument, a constant other than NULL, stays the same. Adding a constant, subtracting one and
     * multiplying by a positive one keep the order. A NULL argument gives a NULL result, the smallest LONG, which keeps
     * the order; an operation that reverses it, such as multiplying by a negative constant, would move NULL from the
     * least to the greatest value, so it keeps none. Like every LONG result, the values wrap around at the bounds of
     * the type, where they keep no order.
     */
    static int orderArgumentIndex(FunctionExpression call, MonotonicTimestampFunctionFactory.ConstantArguments arguments) {
        final Operation operation = operationOf(call);
        if (operation == null || call.getDataType() != ColumnType.LONG || call.getArgumentCount() != 2) {
            return -1;
        }
        final boolean isLeftConstant = call.argumentAt(0) instanceof ConstantExpression;
        if (isLeftConstant == call.argumentAt(1) instanceof ConstantExpression) {
            return -1;
        }
        final int orderIndex = isLeftConstant ? 1 : 0;
        final long constant = arguments.constant(call.argumentAt(1 - orderIndex)).getLong(null);
        if (constant == Numbers.LONG_NULL) {
            return -1;
        }
        return switch (operation) {
            case ADD -> orderIndex;
            case SUBTRACT -> isLeftConstant ? -1 : orderIndex;
            case MULTIPLY -> constant > 0 ? orderIndex : -1;
            case NEGATE -> -1;
        };
    }

    /**
     * The operation the built function computes.
     */
    Operation getArithmeticOperation();

    /**
     * An arithmetic operation: the negation of one argument, or an operation over two, the left one first.
     */
    enum Operation {
        ADD, SUBTRACT, MULTIPLY, NEGATE
    }
}
