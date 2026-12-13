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
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

/**
 * Declared by a factory of a comparison for order of two arguments, such as {@code <}, which no NULL satisfies, see
 * {@link NullValue#ordering}: the call is false when either argument is NULL. Its negation, such as {@code >=}, holds
 * NULL equal to NULL and to no other value, see {@link NullValue#negatedOrdering}: it is true when both arguments are
 * NULL and false when exactly one is. A factory that reads both arguments as another type names it, see
 * {@link #getComparedType()} and {@link NullValue#orderingAs}.
 */
public interface OrderingFunctionFactory extends ComparisonFunctionFactory {

    @Override
    default int getNegatedNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        final short type = getComparedType();
        return type == ColumnType.UNDEFINED ? NullValue.negatedOrdering(argValues) : NullValue.negatedOrderingAs(args, argValues, type);
    }

    @Override
    default int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        final short type = getComparedType();
        return type == ColumnType.UNDEFINED ? NullValue.ordering(argValues) : NullValue.orderingAs(args, argValues, type);
    }
}
