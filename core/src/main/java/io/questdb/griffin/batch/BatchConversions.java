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
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.cast.CastStrToRegClassFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.datetime.millitime.DateFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * The conversion table: reads an operand of one SQL type as a fixed-width value of a {@code target} type, the way
 * legacy reads it in a {@link Mode}. It has a section for each source value class; a conversion whose row can fail
 * declares it as it is built, see {@link BatchExpressionCompiler#fallible}, and {@link #convertsWithoutFailure} sums the
 * declarations up by source type. It converts every operand the binder lets a position of its type read; a source and
 * target SQL has no conversion between raise an assertion, see {@link #unconverted}.
 * <p>
 * The fixed-source section converts with {@link BatchPrimitiveCast}. The text section reads STRING, VARCHAR and
 * SYMBOL operands through their text readers, {@link BatchExpressionCompiler#text}, and reads a CHAR as text. Wide and
 * decimal sources are cast by their own families.
 */
final class BatchConversions {
    private BatchConversions() {
    }

    /**
     * The explicit cast of {@code source} to {@code target} by an overload that declares the operand as
     * {@code declared}: an operand the overload declares as text, a CHAR's included, casts as text.
     */
    static FixedWidthKernel cast(BoundExpression source, int declared, int target, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        if (target == ColumnType.REGCLASS) {
            final TextKernel name = compiler.text(source, input);
            return row -> CastStrToRegClassFunctionFactory.classOid(name.string(row, false));
        }
        return isText(declared) ? parse(source, declared, target, input, compiler) : of(source, target, Mode.CAST, input, compiler);
    }

    /**
     * A CHAR operand read as text, as the text getters of a CHAR function read it: the NUL character reads as NULL.
     */
    static TextKernel charText(BoundExpression source, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        if (source instanceof ConstantExpression constant) {
            final char c = (char) constant.getLongValue();
            return c == 0 ? TextOperands.NULL : TextOperands.string(String.valueOf(c));
        }
        final FixedWidthKernel value = compiler.value(source, input);
        return new Utf16Result() {
            @Override
            public @Nullable CharSequence string(int row, boolean secondary) {
                final char c = (char) value.get(row);
                if (c == 0) {
                    return null;
                }
                final StringSink sink = sink(secondary);
                sink.clear();
                sink.put(c);
                return sink;
            }
        };
    }

    /**
     * Whether a value of {@code type} reads as every type the table converts it to without failing: a primitive other
     * than a CHAR, which reads as a digit, a DATE and a microsecond timestamp, which can overflow nanoseconds. Text
     * parses, and the readers of the other value classes convert by their own rules, which this reads as fallible.
     */
    static boolean convertsWithoutFailure(int type) {
        return ValueFamily.of(type) == ValueFamily.PRIMITIVE && type != ColumnType.CHAR && type != ColumnType.DATE && !ColumnType.isTimestampMicro(type);
    }

    /**
     * The operand {@code source} read as {@code target}. A timestamp target carries its precision; the getter of a
     * timestamp reads an operand in {@link ColumnType#getImplicitTimestampType its own unit}.
     */
    static FixedWidthKernel of(BoundExpression source, int target, Mode mode, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        final int from = source.getDataType();
        if (from == ColumnType.NULL) {
            return new BatchOperands.Constant(FixedBits.nullOf(target));
        }
        return isText(from) ? fromText(source, from, target, mode, input, compiler) : fixed(source, from, target, mode, input, compiler);
    }

    /**
     * The text of a STRING, VARCHAR or SYMBOL operand parsed as a number of type {@code target}, as the getters of a
     * text function parse it: a value that does not parse raises an error.
     */
    static FixedWidthKernel textNumber(BoundExpression source, int target, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        return compiler.fallible(textNumber(compiler.text(source, input), source.getDataType(), target));
    }

    static boolean parsesAggregateText(int source, int target) {
        if (ColumnType.isTimestamp(target)) {
            return ColumnType.isVarcharOrString(source) || ColumnType.isSymbol(source);
        }
        return ColumnType.isVarcharOrString(source) && (target == ColumnType.DOUBLE || target == ColumnType.LONG);
    }

    static FixedWidthKernel parseAggregateText(TextKernel text, int source, int target) {
        return ColumnType.isTimestamp(target) ? temporal(text, source, NanosTimestampDriver.INSTANCE) : textNumber(text, source, target);
    }

    static FixedWidthKernel textNumber(TextKernel text, int source, int target) {
        final boolean utf8 = source == ColumnType.VARCHAR;
        return switch (target) {
            case ColumnType.BYTE -> utf8 ? row -> SqlUtil.implicitCastVarcharAsByte(text.varchar(row, false))
                    : row -> SqlUtil.implicitCastStrAsByte(text.string(row, false));
            case ColumnType.SHORT -> utf8 ? row -> SqlUtil.implicitCastVarcharAsShort(text.varchar(row, false))
                    : row -> SqlUtil.implicitCastStrAsShort(text.string(row, false));
            case ColumnType.CHAR -> utf8 ? row -> SqlUtil.implicitCastVarcharAsChar(text.varchar(row, false))
                    : row -> SqlUtil.implicitCastStrAsChar(text.string(row, false));
            case ColumnType.INT -> utf8 ? row -> SqlUtil.implicitCastVarcharAsInt(text.varchar(row, false))
                    : row -> SqlUtil.implicitCastStrAsInt(text.string(row, false));
            case ColumnType.LONG -> utf8 ? row -> SqlUtil.implicitCastVarcharAsLong(text.varchar(row, false))
                    : row -> SqlUtil.implicitCastStrAsLong(text.string(row, false));
            case ColumnType.FLOAT -> utf8 ? row -> Float.floatToRawIntBits(SqlUtil.implicitCastVarcharAsFloat(text.varchar(row, false)))
                    : row -> Float.floatToRawIntBits(SqlUtil.implicitCastStrAsFloat(text.string(row, false)));
            case ColumnType.DOUBLE -> utf8 ? row -> Double.doubleToRawLongBits(SqlUtil.implicitCastVarcharAsDouble(text.varchar(row, false)))
                    : row -> Double.doubleToRawLongBits(SqlUtil.implicitCastStrAsDouble(text.string(row, false)));
            default -> throw new AssertionError(target);
        };
    }

    /**
     * An explicit cast of a fixed-width value: IPv4 and INT map their NULLs to each other. An IPv4 casts to INT here
     * and to text through the text casts, and a wide or decimal value through its own family, see
     * {@link BatchExpressionCompiler#cast}.
     */
    private static FixedWidthKernel castFixed(BoundExpression source, int from, int target, OutputSchema input,
                                              BatchExpressionCompiler compiler) throws SqlException {
        if (target == ColumnType.IPv4) {
            final FixedWidthKernel address = of(source, ColumnType.INT, Mode.IMPLICIT, input, compiler);
            return row -> {
                final int value = (int) address.get(row);
                return value == Numbers.INT_NULL ? Numbers.IPv4_NULL : value;
            };
        }
        if (from == ColumnType.IPv4 && target == ColumnType.INT) {
            final FixedWidthKernel address = compiler.value(source, input);
            return row -> {
                final int value = (int) address.get(row);
                return value == Numbers.IPv4_NULL ? Numbers.INT_NULL : value;
            };
        }
        if (!BatchPrimitiveCast.isPrimitive(from)) {
            throw unconverted(from, target, Mode.CAST);
        }
        return convert(compiler.value(source, input), from, target, compiler);
    }

    private static FixedWidthKernel convert(FixedWidthKernel value, int from, int to, BatchExpressionCompiler compiler) {
        return BatchPrimitiveCast.compile(value, from, to, compiler);
    }

    private static FixedWidthKernel fixed(BoundExpression source, int from, int target, Mode mode, OutputSchema input,
                                          BatchExpressionCompiler compiler) throws SqlException {
        if (from == target) {
            return compiler.value(source, input);
        }
        if (mode == Mode.CAST) {
            return castFixed(source, from, target, input, compiler);
        }
        return switch (ColumnType.tagOf(target)) {
            // the getters of an IPv4 read its bits
            case ColumnType.INT, ColumnType.LONG -> from == ColumnType.IPv4 ? compiler.value(source, input) : widen(source, from, target, input, compiler);
            // the getter of a DATE reads a timestamp as a date and a number as the date it holds
            case ColumnType.DATE -> ColumnType.isTimestamp(from) ? convert(compiler.value(source, input), from, target, compiler)
                    : number(source, from, input, compiler);
            case ColumnType.TIMESTAMP -> timestamp(source, from, target, mode, input, compiler);
            default -> widen(source, from, target, input, compiler);
        };
    }

    /**
     * A text operand read as a fixed-width value of {@code target}, see {@link #of}. The binder casts a SYMBOL to the
     * number a position of another type reads, so the getters of a SYMBOL read its text as no other number than a CHAR.
     */
    private static FixedWidthKernel fromText(BoundExpression source, int from, int target, Mode mode, OutputSchema input,
                                             BatchExpressionCompiler compiler) throws SqlException {
        if (mode == Mode.CAST) {
            return parse(source, from, target, input, compiler);
        }
        return switch (ColumnType.tagOf(target)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE -> {
                if (from != ColumnType.SYMBOL) {
                    yield textNumber(source, target, input, compiler);
                }
                if (target != ColumnType.CHAR) {
                    throw unconverted(from, target, mode);
                }
                final TextKernel symbol = compiler.text(source, input);
                yield row -> SqlUtil.implicitCastSymbolAsChar(symbol.string(row, false));
            }
            case ColumnType.IPv4 -> {
                final boolean compares = mode == Mode.COMPARE;
                // a comparison reads the address of a constant at compile and of a runtime constant once: the binder casts
                // any other text it compares with an IPv4
                if (compares && source instanceof ConstantExpression constant) {
                    yield new BatchOperands.Constant(SqlUtil.implicitCastStrAsIPv4(constant.getText()));
                }
                if (compares && !isRuntimeConstant(source, compiler)) {
                    throw unconverted(from, target, mode);
                }
                final TextKernel address = compiler.text(source, input);
                final FixedWidthKernel value = row -> SqlUtil.implicitCastStrAsIPv4(address.ascii(row));
                yield compares ? compiler.cache(value) : compiler.fallible(value);
            }
            case ColumnType.DATE -> parsed(temporal(source, input, compiler, MillisTimestampDriver.INSTANCE), source, compiler);
            // the getter of a timestamp reads text as a timestamp in nanoseconds, see ColumnType.getTimestampType
            case ColumnType.TIMESTAMP -> parsed(temporal(source, input, compiler, NanosTimestampDriver.INSTANCE), source, compiler);
            default -> throw unconverted(from, target, mode);
        };
    }

    private static boolean isRuntimeConstant(BoundExpression source, BatchExpressionCompiler compiler) {
        return (source.getFunctionFlags() & BoundExpression.RUNTIME_CONSTANT) != 0 && compiler.isRowIndependent(source);
    }

    private static boolean isText(int type) {
        return ColumnType.isVarcharOrString(type) || type == ColumnType.SYMBOL;
    }

    /** A number read as the LONG it holds. */
    private static FixedWidthKernel number(BoundExpression source, int from, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        return from == ColumnType.LONG ? compiler.value(source, input) : widen(source, from, ColumnType.LONG, input, compiler);
    }

    /**
     * The explicit cast of a text operand, which the overload declares as {@code declared}, to {@code target}: a value
     * that does not parse is NULL.
     */
    private static FixedWidthKernel parse(BoundExpression source, int declared, int target, OutputSchema input,
                                          BatchExpressionCompiler compiler) throws SqlException {
        final TextKernel text = compiler.text(source, input);
        final boolean varchar = declared == ColumnType.VARCHAR;
        return switch (ColumnType.tagOf(target)) {
            case ColumnType.BOOLEAN -> row -> {
                if (varchar) {
                    final Utf8Sequence value = text.varchar(row, false);
                    return value != null && SqlKeywords.isTrueKeyword(value) ? 1 : 0;
                }
                final CharSequence value = text.string(row, false);
                return value != null && SqlKeywords.isTrueKeyword(value) ? 1 : 0;
            };
            case ColumnType.BYTE -> row -> (byte) Numbers.parseIntQuiet(text.ascii(row));
            case ColumnType.SHORT -> row -> (short) Numbers.parseIntQuiet(text.ascii(row));
            case ColumnType.CHAR -> row -> {
                final CharSequence value = text.string(row, false);
                return value == null || value.isEmpty() ? 0 : value.charAt(0);
            };
            case ColumnType.INT -> row -> Numbers.parseIntQuiet(text.ascii(row));
            case ColumnType.LONG -> row -> Numbers.parseLongQuiet(text.ascii(row));
            case ColumnType.FLOAT -> row -> Float.floatToRawIntBits(Numbers.parseFloatQuiet(text.ascii(row)));
            case ColumnType.DOUBLE -> row -> Double.doubleToRawLongBits(Numbers.parseDoubleQuiet(text.ascii(row)));
            case ColumnType.IPv4 -> row -> Numbers.parseIPv4Quiet(text.ascii(row));
            case ColumnType.DATE -> row -> {
                final CharSequence value = text.string(row, false);
                if (value == null) {
                    return Numbers.LONG_NULL;
                }
                try {
                    return declared == ColumnType.SYMBOL ? DateFormatUtils.parseUTCDate(value) : MillisTimestampDriver.floor(value);
                } catch (NumericException e) {
                    return Numbers.LONG_NULL;
                }
            };
            case ColumnType.TIMESTAMP -> {
                final TimestampDriver driver = ColumnType.getTimestampDriver(target);
                yield row -> {
                    try {
                        return varchar ? driver.parseFloorLiteral(text.varchar(row, false)) : driver.parseFloorLiteral(text.string(row, false));
                    } catch (NumericException e) {
                        return Numbers.LONG_NULL;
                    }
                };
            }
            default -> throw unconverted(declared, target, Mode.CAST);
        };
    }

    /**
     * The value of a text operand parsed as a temporal value: once when the expression opens for a runtime constant,
     * otherwise for each row, which fails where its text does not parse.
     */
    private static FixedWidthKernel parsed(FixedWidthKernel value, BoundExpression source, BatchExpressionCompiler compiler) {
        return isRuntimeConstant(source, compiler) ? compiler.cacheDeferred(value) : compiler.fallible(value);
    }

    /** A text operand read as a timestamp of {@code driver}, as the timestamp getters of a text function read it. */
    private static FixedWidthKernel temporal(BoundExpression source, OutputSchema input, BatchExpressionCompiler compiler, TimestampDriver driver) throws SqlException {
        return temporal(compiler.text(source, input), source.getDataType(), driver);
    }

    private static FixedWidthKernel temporal(TextKernel text, int source, TimestampDriver driver) {
        return switch (ColumnType.tagOf(source)) {
            case ColumnType.VARCHAR -> row -> driver.implicitCastVarchar(text.varchar(row, false));
            case ColumnType.SYMBOL -> row -> driver.implicitCast(text.string(row, false), ColumnType.SYMBOL);
            default -> row -> driver.implicitCast(text.borrowedString(row));
        };
    }

    /**
     * The getter of a timestamp reads a DATE in microseconds, a number as the timestamp it holds and a timestamp in its
     * own precision, whatever the precision of the position that reads it; a comparison converts DATE and timestamps to
     * the precision it compares in.
     */
    private static FixedWidthKernel timestamp(BoundExpression source, int from, int target, Mode mode, OutputSchema input,
                                              BatchExpressionCompiler compiler) throws SqlException {
        if (from == ColumnType.DATE) {
            return convert(compiler.value(source, input), from, mode == Mode.COMPARE ? target : ColumnType.TIMESTAMP_MICRO, compiler);
        }
        if (ColumnType.isTimestamp(from)) {
            return mode == Mode.COMPARE ? convert(compiler.value(source, input), from, target, compiler) : compiler.value(source, input);
        }
        return number(source, from, input, compiler);
    }

    /**
     * The error of a conversion the binder never asks for: no position of {@code target} reads a value of {@code from}
     * in {@code mode}.
     */
    private static AssertionError unconverted(int from, int target, Mode mode) {
        return new AssertionError("no " + mode + " conversion of " + ColumnType.nameOf(from) + " to " + ColumnType.nameOf(target));
    }

    /** A wider type that the getter of the overload's declared type reads. */
    private static FixedWidthKernel widen(BoundExpression source, int from, int target, OutputSchema input, BatchExpressionCompiler compiler) throws SqlException {
        if (!BatchPrimitiveCast.isWidening(from, target)) {
            throw unconverted(from, target, Mode.IMPLICIT);
        }
        return convert(compiler.value(source, input), from, target, compiler);
    }

    /** How a read converts, as legacy converts in each position. */
    enum Mode {
        /**
         * The getter of an overload's declared type reads an argument: a text value that does not convert raises an
         * error, the getters of an IPv4 read its bits.
         */
        IMPLICIT,
        /** An explicit cast: a text value that does not parse is NULL, NULL of IPv4 and INT casts to NULL. */
        CAST,
        /**
         * An operand an operation reads in the type it shares with its other operands, as a comparison's or the values a
         * CASE chooses between: as {@link #IMPLICIT}, except that DATE and timestamps convert to the shared precision,
         * and an IPv4 compares only with text that does not change within an execution.
         */
        COMPARE
    }
}
