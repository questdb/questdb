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
import io.questdb.griffin.engine.functions.str.BarFunctionFactory;
import io.questdb.griffin.engine.functions.str.SizePrettyFunctionFactory;
import io.questdb.griffin.engine.functions.str.ToCharBinFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;

/** size_pretty(), bar(), base64() and to_char() of BINARY: text that formats a value. */
final class BatchTextFormat {
    private BatchTextFormat() {
    }

    static TextKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        return switch (operation) {
            case SIZE_PRETTY -> {
                final FixedWidthKernel size = owner.argument(call.argumentAt(0), ColumnType.LONG, input);
                yield new Pretty(size);
            }
            case BAR -> {
                final FixedWidthKernel value = owner.argument(call.argumentAt(0), ColumnType.DOUBLE, input);
                final FixedWidthKernel min = owner.argument(call.argumentAt(1), ColumnType.DOUBLE, input);
                final FixedWidthKernel max = owner.argument(call.argumentAt(2), ColumnType.DOUBLE, input);
                final FixedWidthKernel width = owner.argument(call.argumentAt(3), ColumnType.INT, input);
                yield new Bar(value, min, max, width, owner.getConfiguration().getStrFunctionMaxBufferLength() / 3, call.argumentAt(3).getPosition());
            }
            case BASE64, TO_CHAR_BINARY -> {
                final TextKernel binary = owner.text(call.argumentAt(0), input);
                if (operation == ScalarLowering.Operation.TO_CHAR_BINARY) {
                    yield new BinaryText(binary, -1);
                }
                final FixedWidthKernel max = owner.argument(call.argumentAt(1), ColumnType.INT, input);
                final int n = (int) max.get(0);
                if (n < 1) {
                    throw SqlException.$(call.argumentAt(1).getPosition(), "maxLength has to be greater than 0");
                }
                yield new BinaryText(binary, Math.min(n, owner.getConfiguration().getBinaryEncodingMaxLength()));
            }
            default -> throw new AssertionError(operation);
        };
    }

    private static final class Bar extends Utf8Result {
        private final FixedWidthKernel max;
        private final int maxWidth;
        private final FixedWidthKernel min;
        private final int position;
        private final FixedWidthKernel source;
        private final FixedWidthKernel width;

        Bar(FixedWidthKernel value, FixedWidthKernel min, FixedWidthKernel max, FixedWidthKernel width, int maxWidth, int position) {
            this.source = value;
            this.min = min;
            this.max = max;
            this.width = width;
            this.maxWidth = maxWidth;
            this.position = position;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final double value = Double.longBitsToDouble(source.get(row));
            if (Double.isNaN(value)) {
                return null;
            }
            return BarFunctionFactory.render(value, Double.longBitsToDouble(min.get(row)), Double.longBitsToDouble(max.get(row)),
                    (int) width.get(row), maxWidth, position, sink(secondary));
        }
    }

    private static final class BinaryText extends Utf16Result {
        private final int base64Limit;
        private final TextKernel source;

        BinaryText(TextKernel source, int base64Limit) {
            this.source = source;
            this.base64Limit = base64Limit;
        }

        @Override
        public int length(int row) {
            return base64Limit < 0 ? ToCharBinFunctionFactory.lengthOf(source.binary(row)) : super.length(row);
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final BinarySequence value = source.binary(row);
            if (value == null) {
                return null;
            }
            final StringSink sink = sink(secondary);
            sink.clear();
            if (base64Limit < 0) {
                Chars.toSink(value, sink);
            } else {
                Chars.base64Encode(value, base64Limit, sink);
            }
            return sink;
        }
    }

    private static final class Pretty extends Utf16Result {
        private final FixedWidthKernel source;

        Pretty(FixedWidthKernel size) {
            this.source = size;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final long value = source.get(row);
            if (value == Numbers.LONG_NULL) {
                return null;
            }
            final StringSink sink = sink(secondary);
            SizePrettyFunctionFactory.toSizePretty(sink, value);
            return sink;
        }
    }
}
