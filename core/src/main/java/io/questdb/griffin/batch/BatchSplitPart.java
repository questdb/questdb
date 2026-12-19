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
import io.questdb.griffin.engine.functions.str.SplitPartCharFunctionFactory;
import io.questdb.griffin.engine.functions.str.SplitPartFunctionFactory;
import io.questdb.griffin.engine.functions.str.SplitPartVarcharFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.Nullable;

/** split_part() of text, by a text or a CHAR delimiter. */
final class BatchSplitPart {
    private final @Nullable FixedWidthKernel character;
    private final @Nullable TextKernel delimiter;
    private final FixedWidthKernel index;
    private final TextKernel text;

    private BatchSplitPart(TextKernel text, @Nullable TextKernel delimiter, @Nullable FixedWidthKernel character, FixedWidthKernel index) {
        this.text = text;
        this.delimiter = delimiter;
        this.character = character;
        this.index = index;
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression field = call.argumentAt(2);
        final BoundExpression separator = call.argumentAt(1);
        final boolean usesChar = call.getOverload().getArgType(1) == ColumnType.CHAR;
        final boolean utf8 = call.getDataType() == ColumnType.VARCHAR;
        final boolean constantChar = usesChar && (separator.getFunctionFlags() & BoundExpression.CONSTANT) != 0;
        final FixedWidthKernel c = usesChar ? owner.argument(separator, ColumnType.CHAR, input) : null;
        if (constantChar && c.get(0) == 0) {
            return TextOperands.NULL;
        }
        final FixedWidthKernel index = owner.argument(field, ColumnType.INT, input);
        final int flags = field.getFunctionFlags();
        final int position = field.getPosition();
        if ((flags & BoundExpression.CONSTANT) != 0) {
            final int i = (int) index.get(0);
            if (i == Numbers.INT_NULL) {
                return TextOperands.NULL;
            }
            checkIndex(i, position);
        } else if ((flags & BoundExpression.RUNTIME_CONSTANT) != 0) {
            owner.onOpen((symbols, context) -> checkIndex((int) index.get(0), position));
        } else if (!constantChar) {
            throw SqlException.$(position, usesChar ? "index must be a constant or runtime-constant" : "index must be either a constant expression or a placeholder");
        }
        final TextKernel text = owner.text(call.argumentAt(0), input);
        final TextKernel delimiter = usesChar ? null : owner.text(separator, input);
        final BatchSplitPart args = new BatchSplitPart(text, delimiter, c, index);
        return utf8 ? new Utf8(args) : new Utf16(args);
    }

    private static void checkIndex(int index, int position) throws SqlException {
        if (index == 0) {
            throw SqlException.$(position, "field position must not be zero");
        }
    }

    private static final class Utf16 extends Utf16Result {
        private final BatchSplitPart source;

        Utf16(BatchSplitPart source) {
            this.source = source;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final StringSink sink = sink(secondary);
            sink.clear();
            final CharSequence value = source.text.string(row, false);
            if (source.character != null) {
                final char delimiter = (char) source.character.get(row);
                final int index = (int) source.index.get(row);
                return SplitPartCharFunctionFactory.split(sink, index, value, delimiter);
            }
            final CharSequence delimiter = source.delimiter.string(row, false);
            final int index = (int) source.index.get(row);
            if (value == null || delimiter == null || index == Numbers.INT_NULL) {
                return null;
            }
            SplitPartFunctionFactory.splitToSink(sink, index, value, delimiter);
            return sink;
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final BatchSplitPart source;

        Utf8(BatchSplitPart source) {
            this.source = source;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8StringSink sink = sink(secondary);
            sink.clear();
            final Utf8Sequence value = source.text.varchar(row, false);
            final Utf8Sequence delimiter = source.delimiter.varchar(row, false);
            final int index = (int) source.index.get(row);
            if (value == null || delimiter == null || index == Numbers.INT_NULL) {
                return null;
            }
            SplitPartVarcharFunctionFactory.splitToSink(sink, index, value, delimiter);
            return sink;
        }
    }
}
