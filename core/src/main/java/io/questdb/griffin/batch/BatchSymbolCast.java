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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.cast.CastBooleanToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastCharToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastFloatToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntUnaryOperator;

/**
 * A cast to SYMBOL. A consumer of its keys interns its values in a dictionary of the cast; its text, which a consumer of
 * text alone such as a table writer reads, mints no key, as the cast's legacy function's text does not.
 */
final class BatchSymbolCast extends Utf16Result implements BatchSymbolKeys, BatchKernel.State {
    private final SymbolFunction dictionary;
    private final IntUnaryOperator key;
    private final Text text;
    private boolean hasExecutionResources;

    private BatchSymbolCast(SymbolFunction dictionary, IntUnaryOperator key, Text text) {
        this.dictionary = dictionary;
        this.key = key;
        this.text = text;
    }

    /**
     * The values of {@code arg} as SYMBOL keys of a dictionary of their own; {@code position} is where the errors of the
     * dictionary point.
     */
    static BatchSymbolCast compile(BoundExpression arg, int position, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = arg.getDataType();
        final BatchSymbolCast cast;
        switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.NULL -> {
                final TextKernel value = owner.text(arg, input);
                final var table = new CastStrToSymbolFunctionFactory.Func(StrConstant.NULL, position);
                cast = new BatchSymbolCast(table, row -> table.intern(value.string(row, false)), value::string);
            }
            case ColumnType.BOOLEAN -> {
                final FixedWidthKernel bits = owner.argument(arg, ColumnType.BOOLEAN, input);
                final var table = new CastBooleanToSymbolFunctionFactory.Func(BooleanConstant.FALSE);
                // two keys the dictionary holds from the start
                cast = new BatchSymbolCast(table, row -> (int) bits.get(row), (row, secondary) -> table.valueOf((int) bits.get(row)));
            }
            case ColumnType.CHAR -> {
                final FixedWidthKernel bits = owner.argument(arg, ColumnType.CHAR, input);
                final var table = new CastCharToSymbolFunctionFactory.Func(CharConstant.ZERO, position);
                cast = new BatchSymbolCast(table, row -> table.intern((char) bits.get(row)), (row, secondary) -> table.text((char) bits.get(row), secondary));
            }
            case ColumnType.FLOAT -> {
                final FixedWidthKernel bits = owner.argument(arg, ColumnType.FLOAT, input);
                final var table = new CastFloatToSymbolFunctionFactory.Func(FloatConstant.NULL, position);
                cast = new BatchSymbolCast(table, row -> table.intern(Float.intBitsToFloat((int) bits.get(row))),
                        (row, secondary) -> table.text(Float.intBitsToFloat((int) bits.get(row)), secondary));
            }
            case ColumnType.DOUBLE -> {
                final FixedWidthKernel bits = owner.argument(arg, ColumnType.DOUBLE, input);
                final var table = new CastDoubleToSymbolFunctionFactory.Func(DoubleConstant.NULL, position);
                cast = new BatchSymbolCast(table, row -> table.intern(Double.longBitsToDouble(bits.get(row))),
                        (row, secondary) -> table.text(Double.longBitsToDouble(bits.get(row)), secondary));
            }
            default -> {
                final FixedWidthKernel bits = type == ColumnType.LONG256 ? BatchWideCast.number(arg, ColumnType.LONG, input, owner)
                        : owner.argument(arg, ColumnType.LONG, input);
                final var table = new CastLongToSymbolFunctionFactory.Func(LongConstant.NULL, position);
                cast = new BatchSymbolCast(table, row -> table.intern(bits.get(row)), (row, secondary) -> table.text(bits.get(row), secondary));
            }
        }
        owner.register(cast);
        return cast;
    }

    /**
     * Appends the key of the row to a SYMBOL buffer, or its text to the STRING buffer of a column lowered as text.
     */
    @Override
    public void append(int row, ColumnBuffer buffer) {
        if (buffer.getType() == ColumnType.SYMBOL) {
            buffer.appendSymbolKey(keyAt(row));
        } else {
            buffer.appendStr(string(row, false));
        }
    }

    @Override
    public void close() {
        Misc.free(dictionary);
    }

    @Override
    public void cursorClosed() {
        dictionary.cursorClosed();
        if (!hasExecutionResources) {
            Misc.free(dictionary);
        }
    }

    @Override
    public SymbolFunction dictionary() {
        return dictionary;
    }

    @Override
    public int keyAt(int row) {
        return key.applyAsInt(row);
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        hasExecutionResources = context.getExecutionResources() != null;
        dictionary.init(input, context);
    }

    @Override
    public CharSequence string(int row, boolean secondary) {
        return text.of(row, secondary);
    }

    @FunctionalInterface
    private interface Text {
        @Nullable CharSequence of(int row, boolean secondary);
    }
}
