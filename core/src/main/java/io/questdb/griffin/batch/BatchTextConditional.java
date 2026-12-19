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
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * CASE, SWITCH, COALESCE and NULLIF over text values, in the encoding {@code T} of the result: the value of the
 * branch a CASE or SWITCH chooses, the first non-NULL value of a COALESCE, or NULLIF's first value unless the second
 * equals it.
 */
abstract class BatchTextConditional<T> {
    final @Nullable FixedWidthKernel choice;
    final ObjList<TextKernel> values;
    private final boolean nullIf;

    private BatchTextConditional(@Nullable FixedWidthKernel choice, boolean nullIf, ObjList<TextKernel> values) {
        this.choice = choice;
        this.nullIf = nullIf;
        this.values = values;
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final ObjList<TextKernel> values = new ObjList<>(call.getArgumentCount());
        final FixedWidthKernel choice;
        if (operation == ScalarLowering.Operation.CASE || operation == ScalarLowering.Operation.SWITCH) {
            choice = BatchConditional.choose(call, input, owner, e -> {
                final int branch = values.size();
                values.add(owner.text(e, input));
                return row -> branch;
            }, -1);
        } else {
            choice = null;
            for (int i = 0; i < call.getArgumentCount(); i++) {
                values.add(owner.text(call.argumentAt(i), input));
            }
        }
        final boolean nullIf = operation == ScalarLowering.Operation.NULLIF;
        return call.getDataType() == ColumnType.VARCHAR ? new Utf8(new Utf8Values(choice, nullIf, values)) : new Utf16(new Utf16Values(choice, nullIf, values));
    }

    final T result(int row, boolean secondary, boolean retain) {
        T value = null;
        if (choice != null) {
            final int index = (int) choice.get(row);
            if (index >= 0) {
                value = read(values.getQuick(index), row, secondary);
            }
        } else if (nullIf) {
            value = read(values.getQuick(0), row, secondary);
            if (value == null) {
                return null;
            }
            value = copy(value, secondary);
            final T other = read(values.getQuick(1), row, secondary);
            return other != null && equal(value, other) ? null : value;
        } else {
            for (int j = 0, n = values.size(); j < n && value == null; j++) {
                value = read(values.getQuick(j), row, secondary);
            }
        }
        return retain && value != null ? copy(value, secondary) : value;
    }

    abstract T copy(T value, boolean secondary);

    abstract boolean equal(T left, T right);

    abstract T read(TextKernel operand, int row, boolean secondary);

    private static final class Utf16 extends Utf16Result {
        private final Utf16Values conditional;

        private Utf16(Utf16Values conditional) {
            this.conditional = conditional;
        }

        @Override
        public void append(int row, ColumnBuffer buffer) {
            buffer.appendStr(conditional.result(row, false, false));
        }

        @Override
        public @Nullable CharSequence borrowedString(int row) {
            return conditional.result(row, false, false);
        }

        @Override
        public int length(int row) {
            if (conditional.choice != null) {
                final int index = (int) conditional.choice.get(row);
                return index < 0 ? TableUtils.NULL_LEN : conditional.values.getQuick(index).length(row);
            }
            return TableUtils.lengthOf(conditional.result(row, false, false));
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            return conditional.result(row, secondary, true);
        }
    }

    private static final class Utf16Values extends BatchTextConditional<CharSequence> {
        private final StringSink a = new StringSink();
        private final StringSink b = new StringSink();

        private Utf16Values(@Nullable FixedWidthKernel choice, boolean nullIf, ObjList<TextKernel> values) {
            super(choice, nullIf, values);
        }

        @Override
        CharSequence copy(CharSequence value, boolean secondary) {
            final StringSink sink = secondary ? b : a;
            sink.clear();
            sink.put(value);
            return sink;
        }

        @Override
        boolean equal(CharSequence left, CharSequence right) {
            return Chars.equals(left, right);
        }

        @Override
        CharSequence read(TextKernel operand, int row, boolean secondary) {
            return operand.string(row, secondary);
        }
    }

    private static final class Utf8 extends Utf8Result {
        private final Utf8Values conditional;

        private Utf8(Utf8Values conditional) {
            this.conditional = conditional;
        }

        @Override
        public void append(int row, ColumnBuffer buffer) {
            buffer.appendVarchar(conditional.result(row, false, false));
        }

        @Override
        public long byteLength(int row) {
            final Utf8Sequence value = conditional.result(row, false, false);
            return value == null ? TableUtils.NULL_LEN : value.size();
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            return conditional.result(row, secondary, true);
        }
    }

    private static final class Utf8Values extends BatchTextConditional<Utf8Sequence> {
        private final Utf8StringSink a = new Utf8StringSink();
        private final Utf8StringSink b = new Utf8StringSink();

        private Utf8Values(@Nullable FixedWidthKernel choice, boolean nullIf, ObjList<TextKernel> values) {
            super(choice, nullIf, values);
        }

        @Override
        Utf8Sequence copy(Utf8Sequence value, boolean secondary) {
            final Utf8StringSink sink = secondary ? b : a;
            sink.clear();
            sink.put(value);
            return sink;
        }

        @Override
        boolean equal(Utf8Sequence left, Utf8Sequence right) {
            return Utf8s.equals(left, right);
        }

        @Override
        Utf8Sequence read(TextKernel operand, int row, boolean secondary) {
            return operand.varchar(row, secondary);
        }
    }
}
