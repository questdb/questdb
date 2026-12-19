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
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.str.ReplaceStrFunctionFactory;
import io.questdb.griffin.engine.functions.str.ReplaceVarcharFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

/** replace() of text. */
final class BatchTextReplace {
    private final int limit;
    private final TextKernel pattern;
    private final TextKernel replacement;
    private final TextKernel text;

    private BatchTextReplace(TextKernel text, TextKernel pattern, TextKernel replacement, int limit) {
        this.text = text;
        this.pattern = pattern;
        this.replacement = replacement;
        this.limit = limit;
    }

    static BatchKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression source = call.argumentAt(0);
        final BoundExpression term = call.argumentAt(1);
        final BoundExpression with = call.argumentAt(2);
        if (call.getDataType() == ColumnType.SYMBOL) {
            // only the factory's return of its SYMBOL argument, for an empty term, has the SYMBOL type
            return BatchSymbolCast.compile(source, call.getPosition(), input, owner);
        }
        final boolean utf8 = call.getDataType() == ColumnType.VARCHAR;
        final int termLength = constantLength(term);
        if (termLength == TableUtils.NULL_LEN || constantLength(with) == TableUtils.NULL_LEN) {
            return TextOperands.NULL;
        }
        final int valueLength = constantLength(source);
        if (termLength == 0 || valueLength == TableUtils.NULL_LEN || !utf8 && valueLength == 0) {
            // the factory returns its first argument as the call, which has the argument's type
            return owner.argumentValue(source, input);
        }
        final BatchTextReplace args = new BatchTextReplace(owner.text(source, input), owner.text(term, input), owner.text(with, input),
                owner.getConfiguration().getStrFunctionMaxBufferLength());
        return utf8 ? new Utf8(args) : new Utf16(args);
    }

    private static int constantLength(BoundExpression expr) {
        if (!(expr instanceof ConstantExpression constant)) {
            return -2;
        }
        if (constant.getDataType() == ColumnType.CHAR) {
            return constant.getLongValue() == 0 ? TableUtils.NULL_LEN : 1;
        }
        return TableUtils.lengthOf(constant.getText());
    }

    private static final class Utf16 extends Utf16Result {
        private final BatchTextReplace source;

        Utf16(BatchTextReplace source) {
            this.source = source;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.text.string(row, secondary);
            if (value == null) {
                return null;
            }
            final StringSink sink = sink(secondary);
            sink.clear();
            return (CharSequence) ReplaceStrFunctionFactory.replace(value, source.pattern.string(row, secondary),
                    source.replacement.string(row, secondary), sink, source.limit);
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final BatchTextReplace source;

        Utf8(BatchTextReplace source) {
            this.source = source;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8Sequence value = source.text.varchar(row, secondary);
            if (value == null) {
                return null;
            }
            final Utf8StringSink sink = sink(secondary);
            sink.clear();
            return ReplaceVarcharFunctionFactory.replace(value, source.pattern.varchar(row, secondary),
                    source.replacement.varchar(row, secondary), sink, source.limit);
        }
    }
}
