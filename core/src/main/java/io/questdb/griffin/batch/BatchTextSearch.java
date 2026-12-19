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
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

final class BatchTextSearch {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final boolean utf8 = call.getOverload().getArgType(0) == ColumnType.VARCHAR;
        final TextKernel left = owner.text(call.argumentAt(0), input);
        switch (operation) {
            case LENGTH_STR -> {
                return left::length;
            }
            case LENGTH_VARCHAR -> {
                return row -> Utf8s.length(left.varchar(row, false));
            }
            case LENGTH_SYMBOL -> {
                return row -> {
                    final CharSequence symbol = left.string(row, false);
                    return symbol == null ? -1 : symbol.length();
                };
            }
            case LENGTH_BINARY, LENGTH_BYTES -> {
                return left::byteLength;
            }
            default -> {
            }
        }
        final BoundExpression pattern = call.argumentAt(1);
        final boolean prefix = operation == ScalarLowering.Operation.STARTS_WITH;
        if (pattern instanceof ConstantExpression constant && (constant.getDataType() == ColumnType.CHAR ? constant.getLongValue() == 0 : constant.getText() == null)) {
            if (utf8 || !prefix) {
                return row -> prefix ? 0 : Numbers.INT_NULL;
            }
        }
        if (call.getOverload().getArgType(1) == ColumnType.CHAR) {
            final FixedWidthKernel right = owner.value(pattern, input);
            return row -> {
                final CharSequence value = left.string(row, false);
                if (value == null) {
                    return Numbers.INT_NULL;
                }
                final char c = (char) right.get(row);
                return c == 0 ? Numbers.INT_NULL : Chars.indexOf(value, c) + 1;
            };
        }
        final TextKernel right = owner.text(pattern, input);
        if (utf8) {
            return row -> {
                final Utf8Sequence value = left.varchar(row, false);
                if (!prefix && value == null) {
                    return Numbers.INT_NULL;
                }
                final Utf8Sequence needle = right.varchar(row, true);
                if (prefix) {
                    return value != null && needle != null && Utf8s.startsWith(value, needle) ? 1 : 0;
                }
                return needle == null ? Numbers.INT_NULL : Utf8s.strpos(value, needle);
            };
        }
        return row -> {
            final CharSequence value = left.string(row, false);
            if (!prefix && value == null) {
                return Numbers.INT_NULL;
            }
            final CharSequence needle = right.string(row, true);
            if (prefix) {
                return value != null && needle != null && Chars.startsWith(value, needle) ? 1 : 0;
            }
            return needle == null ? Numbers.INT_NULL : Chars.indexOf(value, 0, value.length(), needle) + 1;
        };
    }
}
