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

import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Declared by a factory whose calls add a stride of a period unit to a timestamp, as
 * {@code dateadd(unit, stride, timestamp)} does: where the unit, the stride and the timestamp are among the arguments.
 * Filter pushdown moves a predicate below a projection of such a call over an input column, and interval extraction
 * inverts the call by shifting the intervals of the predicate back by the stride; the binder designates a projection
 * of such a call over the designated timestamp, and the EXPIRE ROWS validator proves that such a look-back of a clock
 * advances with it.
 */
public interface TimestampOffsetFunctionFactory {

    /**
     * True when the call has the shape of a projected timestamp offset: a call of a
     * {@link TimestampOffsetFunctionFactory} with constant unit and stride arguments over a column or another
     * projected timestamp offset.
     */
    static boolean isProjectedOffset(FunctionExpression call) {
        final TimestampOffsetFunctionFactory layout = of(call);
        if (layout == null) {
            return false;
        }
        if (!(call.argumentAt(layout.getOffsetUnitIndex()) instanceof ConstantExpression)
                || !(call.argumentAt(layout.getOffsetStrideIndex()) instanceof ConstantExpression)) {
            return false;
        }
        final BoundExpression timestamp = call.argumentAt(layout.getOffsetTimestampIndex());
        return timestamp instanceof ColumnExpression
                || timestamp instanceof FunctionExpression inner && inner.isProjectedOffset();
    }

    /**
     * The factory of a bound call that declares this interface, null for any other expression.
     */
    static @Nullable TimestampOffsetFunctionFactory of(BoundExpression expression) {
        return expression instanceof FunctionExpression call && call.getOverload() != null
                && call.getOverload().getFactory() instanceof TimestampOffsetFunctionFactory factory ? factory : null;
    }

    /**
     * The factory that declares this interface among the overloads a function node of the SQL text may call with its
     * argument count, null when none does or the node calls no function.
     */
    static @Nullable TimestampOffsetFunctionFactory of(FunctionFactoryCache cache, @Nullable ExpressionNode node) {
        if (node == null || node.type != ExpressionNode.FUNCTION || node.args.size() != node.paramCount) {
            return null;
        }
        final ObjList<FunctionFactoryDescriptor> overloads = cache.getOverloadList(node.token);
        for (int i = 0, n = overloads == null ? 0 : overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = overloads.getQuick(i);
            if (overload.getSigArgCount() == node.paramCount && overload.getFactory() instanceof TimestampOffsetFunctionFactory factory) {
                return factory;
            }
        }
        return null;
    }

    /**
     * The argument of a function node of the SQL text at the index a call declares, see {@link #of(FunctionFactoryCache, ExpressionNode)}:
     * the node holds its arguments last to first.
     */
    static ExpressionNode argument(ExpressionNode node, int index) {
        return node.args.getQuick(node.paramCount - 1 - index);
    }

    /**
     * The index of the stride argument, the number of units the call adds.
     */
    int getOffsetStrideIndex();

    /**
     * The index of the timestamp argument the call adds the stride to.
     */
    int getOffsetTimestampIndex();

    /**
     * The index of the period unit argument, a character such as {@code 'h'}.
     */
    int getOffsetUnitIndex();
}
