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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.str.SubStringFromFunctionFactory;
import io.questdb.griffin.engine.functions.str.SubStringFunctionFactory;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;

/** left(), right() and substring() of text. */
final class BatchTextSlice {
    private BatchTextSlice() {
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean utf8 = call.getDataType() == ColumnType.VARCHAR;
        final TextKernel source = owner.text(call.argumentAt(0), input);
        final FixedWidthKernel count = owner.argument(call.argumentAt(1), ColumnType.INT, input);
        if (call.getArgumentCount() == 3) {
            final FixedWidthKernel length = owner.argument(call.argumentAt(2), ColumnType.INT, input);
            final boolean beforeStart = call.argumentAt(1) instanceof ConstantExpression
                    && call.argumentAt(2) instanceof ConstantExpression && (int) count.get(0) + (int) length.get(0) < 1;
            return new Substring(source, count, length, beforeStart);
        }
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == ScalarLowering.Operation.SUBSTRING) {
            return new SubstringFrom(source, count);
        }
        final boolean left = operation == ScalarLowering.Operation.LEFT;
        return utf8 ? new Utf8(source, count, left) : new Utf16(source, count, left);
    }

    private static final class Substring extends Utf16Result {
        private final boolean beforeStart;
        private final FixedWidthKernel length;
        private final TextKernel source;
        private final FixedWidthKernel start;

        Substring(TextKernel source, FixedWidthKernel start, FixedWidthKernel length, boolean beforeStart) {
            this.source = source;
            this.start = start;
            this.length = length;
            this.beforeStart = beforeStart;
        }

        @Override
        public int length(int row) {
            return SubStringFunctionFactory.sliceLength(source.length(row), (int) start.get(row), (int) length.get(row));
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.string(row, false);
            if (value == null || beforeStart) {
                return null;
            }
            return SubStringFunctionFactory.slice(sink(secondary), value, (int) start.get(row), (int) length.get(row));
        }
    }

    private static final class SubstringFrom extends Utf16Result {
        private final TextKernel source;
        private final FixedWidthKernel start;

        SubstringFrom(TextKernel source, FixedWidthKernel start) {
            this.source = source;
            this.start = start;
        }

        @Override
        public int length(int row) {
            return SubStringFromFunctionFactory.sliceLength(source.length(row), (int) start.get(row));
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.string(row, false);
            final int from = (int) start.get(row);
            return value == null || from == Numbers.INT_NULL ? null : SubStringFromFunctionFactory.slice(sink(secondary), value, from);
        }
    }

    private static final class Utf16 extends Utf16Result {
        private final FixedWidthKernel count;
        private final boolean left;
        private final TextKernel source;

        Utf16(TextKernel source, FixedWidthKernel count, boolean left) {
            this.source = source;
            this.count = count;
            this.left = left;
        }

        @Override
        public int length(int row) {
            final int n = (int) count.get(row);
            if (!left && n == Numbers.INT_NULL) {
                return TableUtils.NULL_LEN;
            }
            final int length = source.length(row);
            return length == TableUtils.NULL_LEN || n == Numbers.INT_NULL ? TableUtils.NULL_LEN : Chars.sliceLength(length, n);
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.string(row, false);
            final int n = (int) count.get(row);
            if (value == null || n == Numbers.INT_NULL) {
                return null;
            }
            final StringSink sink = sink(secondary);
            final int length = value.length();
            final int amount = Chars.sliceLength(length, n);
            sink.clear();
            sink.put(value, left ? 0 : length - amount, left ? amount : length);
            return sink;
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final FixedWidthKernel count;
        private final boolean left;
        private final TextKernel source;

        Utf8(TextKernel source, FixedWidthKernel count, boolean left) {
            this.source = source;
            this.count = count;
            this.left = left;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8Sequence value = source.varchar(row, false);
            final int n = (int) count.get(row);
            if (value == null || n == Numbers.INT_NULL) {
                return null;
            }
            final int chars = Utf8s.validateUtf8(value);
            if (chars < 0) {
                return null;
            }
            final Utf8StringSink sink = sink(secondary);
            final int amount = Chars.sliceLength(chars, n);
            sink.clear();
            Utf8s.strCpy(value, left ? 0 : chars - amount, left ? amount : chars, sink);
            return sink;
        }
    }
}
