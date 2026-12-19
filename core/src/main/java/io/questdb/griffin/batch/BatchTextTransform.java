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
import io.questdb.griffin.engine.functions.bin.Base64DecodeFunctionFactory;
import io.questdb.griffin.engine.functions.str.QuoteIdentFunctionFactory;
import io.questdb.griffin.engine.functions.str.QuoteIdentVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.TrimType;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.str.Digest;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;

/** The unary transforms of text: case, trim, quoting, digests and base64 decoding. */
final class BatchTextTransform {
    private BatchTextTransform() {
    }

    static TextKernel decode(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        return new DecodedBinary(owner.text(call.argumentAt(0), input));
    }

    static TextKernel unary(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final TrimType trim = switch (operation) {
            case TRIM -> TrimType.TRIM;
            case LTRIM -> TrimType.LTRIM;
            case RTRIM -> TrimType.RTRIM;
            default -> null;
        };
        final boolean returnsUtf8 = call.getDataType() == ColumnType.VARCHAR;
        final TextKernel source = owner.text(call.argumentAt(0), input);
        if (operation == ScalarLowering.Operation.QUOTE_IDENT) {
            return returnsUtf8 ? new QuoteUtf8(source) : new QuoteUtf16(source);
        }
        if (returnsUtf8) {
            if (trim != null) {
                return new TrimUtf8(source, trim);
            }
            final Digest.DigestAlgorithm algorithm = switch (operation) {
                case MD5 -> Digest.DigestAlgorithm.MD5;
                case SHA1 -> Digest.DigestAlgorithm.SHA1;
                case SHA256 -> Digest.DigestAlgorithm.SHA256;
                default -> throw new AssertionError(operation);
            };
            return new DigestUtf8(source, algorithm, call.getOverload().getArgType(0) == ColumnType.BINARY);
        }
        return new TransformUtf16(source, trim, operation == ScalarLowering.Operation.UPPER);
    }

    private static final class DecodedBinary extends BinaryResult {
        private final Base64DecodeFunctionFactory.Decoder decoder = new Base64DecodeFunctionFactory.Decoder();
        private final TextKernel input;

        DecodedBinary(TextKernel input) {
            this.input = input;
        }

        @Override
        public BinarySequence binary(int row) {
            return decoder.decode(input.string(row, false));
        }
    }

    private static final class DigestUtf8 extends Utf8Result {
        private final boolean binary;
        private final Digest digest;
        private final TextKernel source;

        DigestUtf8(TextKernel source, Digest.DigestAlgorithm algorithm, boolean binary) {
            this.source = source;
            this.binary = binary;
            this.digest = new Digest(algorithm);
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8StringSink sink = sink(secondary);
            sink.clear();
            if (binary) {
                final BinarySequence value = source.binary(row);
                if (value == null) {
                    return null;
                }
                digest.hash(value, sink);
            } else {
                final Utf8Sequence value = source.varchar(row, secondary);
                if (value == null) {
                    return null;
                }
                digest.hash(value, sink);
            }
            return sink;
        }
    }

    private static final class QuoteUtf16 extends Utf16Result {
        private final TextKernel source;

        QuoteUtf16(TextKernel source) {
            this.source = source;
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            return QuoteIdentFunctionFactory.quote(sink(secondary), source.string(row, false));
        }
    }

    private static final class QuoteUtf8 extends Utf8Result {
        private final TextKernel source;

        QuoteUtf8(TextKernel source) {
            this.source = source;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            return QuoteIdentVarcharFunctionFactory.quote(sink(secondary), source.varchar(row, secondary));
        }
    }

    private static final class TransformUtf16 extends Utf16Result {
        private final TextKernel source;
        private final TrimType trim;
        private final boolean upper;

        private TransformUtf16(TextKernel source, TrimType trim, boolean upper) {
            this.source = source;
            this.trim = trim;
            this.upper = upper;
        }

        @Override
        public int length(int row) {
            final int length = source.length(row);
            if (trim == null || length == TableUtils.NULL_LEN) {
                return length;
            }
            final StringSink sink = sink(false);
            Chars.trim(trim, source.string(row, false), sink);
            return sink.length();
        }

        @Override
        public CharSequence string(int row, boolean secondary) {
            final CharSequence value = source.string(row, false);
            if (value == null) {
                return null;
            }
            final StringSink sink = sink(secondary);
            if (trim != null) {
                Chars.trim(trim, value, sink);
            } else {
                sink.clear();
                if (upper) {
                    Chars.toUpperCase(value, sink);
                } else {
                    Chars.toLowerCase(value, sink);
                }
            }
            return sink;
        }
    }

    private static final class TrimUtf8 extends Utf8Result {
        private final TextKernel source;
        private final TrimType trim;

        TrimUtf8(TextKernel source, TrimType trim) {
            this.source = source;
            this.trim = trim;
        }

        @Override
        public Utf8Sequence varchar(int row, boolean secondary) {
            final Utf8Sequence value = source.varchar(row, false);
            if (value == null) {
                return null;
            }
            final Utf8StringSink sink = sink(secondary);
            sink.clear();
            Utf8s.trim(trim, value, sink);
            return sink;
        }
    }
}
