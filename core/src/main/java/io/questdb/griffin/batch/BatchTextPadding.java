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
import io.questdb.griffin.engine.functions.str.LPadFunctionFactory;
import io.questdb.griffin.engine.functions.str.LPadStrFunctionFactory;
import io.questdb.griffin.engine.functions.str.LPadVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.LPadVarcharVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.RPadFunctionFactory;
import io.questdb.griffin.engine.functions.str.RPadStrFunctionFactory;
import io.questdb.griffin.engine.functions.str.RPadVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.RPadVarcharVarcharFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.Nullable;

/** lpad() and rpad() of text. */
final class BatchTextPadding {
    private final FixedWidthKernel count;
    private final @Nullable TextKernel fill;
    private final boolean fillBeforeCount;
    private final boolean left;
    private final int maxLength;
    private final TextKernel text;

    private BatchTextPadding(TextKernel text, FixedWidthKernel count, @Nullable TextKernel fill, boolean fillBeforeCount, boolean left, int maxLength) {
        this.text = text;
        this.count = count;
        this.fill = fill;
        this.fillBeforeCount = fillBeforeCount;
        this.left = left;
        this.maxLength = maxLength;
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean utf8 = call.getDataType() == ColumnType.VARCHAR;
        final BoundExpression string = call.argumentAt(0);
        final TextKernel text = owner.text(string, input);
        final FixedWidthKernel count = owner.argument(call.argumentAt(1), ColumnType.INT, input);
        TextKernel fill = null;
        boolean fillBeforeCount = false;
        if (call.getArgumentCount() == 3) {
            final BoundExpression pattern = call.argumentAt(2);
            fill = owner.text(pattern, input);
            fillBeforeCount = (string.getFunctionFlags() & BoundExpression.CONSTANT) != 0
                    && (pattern.getFunctionFlags() & BoundExpression.CONSTANT) == 0;
        }
        final BatchTextPadding pad = new BatchTextPadding(text, count, fill, fillBeforeCount, call.getOverload().getScalarLowering() == ScalarLowering.Operation.LPAD, owner.getConfiguration().getStrFunctionMaxBufferLength());
        return utf8 ? new Utf8(pad) : new Utf16(pad);
    }

    private static final class Utf16 extends Utf16Result {
        private final BatchTextPadding source;

        Utf16(BatchTextPadding source) {
            this.source = source;
        }

        @Override
        public int length(int row) {
            final CharSequence value = source.text.string(row, false);
            final int n = (int) source.count.get(row);
            final CharSequence fill = source.fill == null ? " " : source.fill.string(row, false);
            return value != null && n >= 0 && fill != null && !fill.isEmpty() ? n : TableUtils.NULL_LEN;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.text.string(row, secondary);
            final int n = (int) source.count.get(row);
            final StringSink sink = sink(secondary);
            if (source.fill == null) {
                return source.left ? LPadFunctionFactory.pad(value, n, sink, source.maxLength)
                        : RPadFunctionFactory.pad(value, n, sink, source.maxLength);
            }
            final CharSequence fill = source.fill.string(row, secondary);
            return source.left ? LPadStrFunctionFactory.pad(value, n, fill, sink, source.maxLength)
                    : RPadStrFunctionFactory.pad(value, n, fill, sink, source.maxLength);
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final BatchTextPadding source;

        Utf8(BatchTextPadding source) {
            this.source = source;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8Sequence value = source.text.varchar(row, secondary);
            final Utf8StringSink sink = sink(secondary);
            if (source.fill == null) {
                final int n = (int) source.count.get(row);
                return source.left ? LPadVarcharFunctionFactory.pad(value, n, sink, source.maxLength)
                        : RPadVarcharFunctionFactory.pad(value, n, sink, source.maxLength);
            }
            final Utf8Sequence fill;
            final int n;
            if (source.fillBeforeCount) {
                fill = source.fill.varchar(row, secondary);
                n = (int) source.count.get(row);
            } else {
                n = (int) source.count.get(row);
                fill = source.fill.varchar(row, secondary);
            }
            return source.left ? LPadVarcharVarcharFunctionFactory.pad(value, n, fill, sink, source.maxLength)
                    : RPadVarcharVarcharFunctionFactory.pad(value, n, fill, sink, source.maxLength);
        }
    }
}
