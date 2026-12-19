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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;

/** The constant text arrays of IN lists, and their subscript. */
final class BatchStringArray {
    private BatchStringArray() {
    }

    /**
     * The items of a text array, which only a constant holds: each function of a text array is a
     * {@link StringArrayConstant}, either already folded into a constant or instantiated from its constant call.
     */
    static StringArrayConstant read(BoundExpression expression, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        assert expression.getDataType() == ColumnType.ARRAY_STRING : expression;
        if (expression instanceof ConstantExpression constant) {
            return constant.getStringArrayValue();
        }
        final Function function = owner.prepareConstant(expression, input);
        if (function instanceof StringArrayConstant array) {
            return array;
        }
        Misc.free(function);
        throw new AssertionError("expected StringArrayConstant: " + expression);
    }

    static TextKernel subscript(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final StringArrayConstant items = read(call.argumentAt(0), input, owner);
        final FixedWidthKernel index = owner.argument(call.argumentAt(1), ColumnType.INT, input);
        return new Utf16Result() {
            @Override
            public CharSequence string(int row, boolean secondary) {
                return items.item((int) index.get(row));
            }
        };
    }
}
