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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.InStrVarcharArrayFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InVarcharVarcharArrayFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Utf8SequenceHashSet;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

/** Membership of text in a VARCHAR array, which is a constant or a bind variable, and NOT_EQ_ALL over a text array. */
final class BatchVarcharArrayMembership {
    private BatchVarcharArrayMembership() {
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel text = owner.text(call.argumentAt(0), input);
        return switch (call.getOverload().getArgType(0)) {
            case ColumnType.VARCHAR -> {
                final Utf8SequenceHashSet values = new Utf8SequenceHashSet();
                owner.prepare(call, 1, 2, (arrays, positions) -> InVarcharVarcharArrayFunctionFactory.populate(values, arrays.getQuick(1).getArray(null)));
                yield row -> values.contains(text.varchar(row, false)) ? 1 : 0;
            }
            case ColumnType.STRING -> {
                final CharSequenceHashSet values = new CharSequenceHashSet();
                owner.prepare(call, 1, 2, (arrays, positions) -> InStrVarcharArrayFunctionFactory.populate(values, arrays.getQuick(1).getArray(null)));
                yield row -> values.contains(text.string(row, false)) ? 1 : 0;
            }
            default -> {
                final CharSequenceHashSet values = new CharSequenceHashSet();
                owner.prepare(call, 1, 2, (arrays, positions) -> InStrVarcharArrayFunctionFactory.populate(values, arrays.getQuick(1).getArray(null)));
                yield new BatchSymbolIn(text, values, owner);
            }
        };
    }

    static FixedWidthKernel excludesAll(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final var array = BatchStringArray.read(call.argumentAt(1), input, owner);
        if (array.size() == 0) {
            return row -> 1;
        }
        final TextKernel text = owner.text(call.argumentAt(0), input);
        final int argType = call.getOverload().getArgType(0);
        if (argType == ColumnType.VARCHAR) {
            final Utf8SequenceHashSet values = new Utf8SequenceHashSet();
            final Utf8StringSink sink = Misc.getThreadLocalUtf8Sink();
            for (int i = 0; i < array.size(); i++) {
                sink.clear();
                sink.put(array.item(i));
                values.add(sink);
            }
            return row -> {
                final Utf8Sequence value = text.varchar(row, false);
                return value != null && values.excludes(value) ? 1 : 0;
            };
        }
        final CharSequenceHashSet values = new CharSequenceHashSet();
        for (int i = 0; i < array.size(); i++) {
            values.add(array.item(i));
        }
        if (argType == ColumnType.SYMBOL) {
            return BatchSymbolIn.excludes(text, values, owner);
        }
        return row -> {
            final CharSequence value = text.string(row, false);
            return value != null && values.excludes(value) ? 1 : 0;
        };
    }
}
