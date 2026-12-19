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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.str.ConcatFunctionFactory;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

/** concat() of values of any type, as text. */
final class BatchConcatText extends Utf16Result {
    private final ObjList<Argument> arguments;

    private BatchConcatText(ObjList<Argument> arguments) {
        this.arguments = arguments;
    }

    static BatchConcatText compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int count = call.getArgumentCount();
        if (count == 0) {
            throw SqlException.$(call.getPosition(), "no arguments provided");
        }
        final ObjList<Argument> arguments = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            arguments.add(argument(call.argumentAt(i), input, owner));
        }
        return new BatchConcatText(arguments);
    }

    @Override
    public CharSequence string(int row, boolean secondary) {
        final StringSink sink = sink(secondary);
        sink.clear();
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).put(row, sink);
        }
        return sink;
    }

    private static Argument argument(BoundExpression arg, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = arg.getDataType();
        if (arg instanceof BindVariableExpression bind) {
            final BindParameter variable = BindParameter.of(bind);
            final int pos = bind.getPosition();
            final Decimal256 scratch256 = new Decimal256();
            final Decimal128 scratch128 = new Decimal128();
            class Parameter implements Argument, BatchKernel.State {
                private ConcatFunctionFactory.TypeAdapter format;
                private Function parameter;

                @Override
                public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
                    parameter = variable.open(symbols, context);
                    format = ConcatFunctionFactory.adapter(parameter, pos);
                }

                @Override
                public void put(int row, StringSink sink) {
                    format.sink(scratch256, scratch128, sink, parameter, null);
                }
            }
            final Parameter parameter = new Parameter();
            owner.register(parameter);
            if (owner.readsRecord()) {
                return parameter;
            }
            final StringSink text = new StringSink();
            owner.onOpen((s, c) -> {
                text.clear();
                parameter.put(0, text);
            });
            return (row, sink) -> sink.put(text);
        }
        if (!ConcatFunctionFactory.isSupported(type)) {
            // legacy rejects the argument as the call initializes, before any row
            final int position = arg.getPosition();
            owner.onOpen((symbols, context) -> {
                throw ConcatFunctionFactory.unsupportedType(type, position);
            });
            return (row, sink) -> { };
        }
        if (ColumnType.isDecimal(type)) {
            final DecimalKernel decimal = owner.decimal(arg, input);
            final Decimal256 scratch = new Decimal256();
            final int precision = ColumnType.getDecimalPrecision(type);
            final int scale = ColumnType.getDecimalScale(type);
            return (row, sink) -> {
                decimal.load(row, scratch);
                Decimals.append(scratch, precision, scale, sink);
            };
        }
        switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL:
                final TextKernel text = owner.text(arg, input);
                return (row, sink) -> sink.put(text.string(row, false));
            case ColumnType.UUID:
                final BatchOperands.FunctionInput uuid = owner.bindInput(arg);
                return (row, sink) -> {
                    final Record record = uuid.record(row);
                    SqlUtil.implicitCastUuidAsStr(uuid.function.getLong128Lo(record), uuid.function.getLong128Hi(record), sink);
                };
            case ColumnType.LONG256:
                final BatchOperands.FunctionInput wide = owner.bindInput(arg);
                return (row, sink) -> wide.function.getLong256(wide.record(row), sink);
            case ColumnType.BINARY, ColumnType.NULL:
                if (arg instanceof FunctionExpression) {
                    owner.bindInput(arg);
                }
                return type == ColumnType.BINARY ? (row, sink) -> sink.putAscii("[]") : (row, sink) -> { };
            default:
                break;
        }
        final FixedWidthKernel value = owner.value(arg, input);
        switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN:
                return (row, sink) -> sink.put(value.get(row) != 0);
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT:
                return (row, sink) -> sink.put((int) value.get(row));
            case ColumnType.CHAR:
                return (row, sink) -> sink.put((char) value.get(row));
            case ColumnType.LONG, ColumnType.DATE:
                return (row, sink) -> sink.put(value.get(row));
            case ColumnType.TIMESTAMP:
                final TimestampDriver driver = ColumnType.getTimestampDriver(type);
                return (row, sink) -> driver.append(sink, value.get(row));
            case ColumnType.FLOAT:
                return (row, sink) -> sink.put(Float.intBitsToFloat((int) value.get(row)));
            case ColumnType.DOUBLE:
                return (row, sink) -> sink.put(Double.longBitsToDouble(value.get(row)));
            case ColumnType.IPv4:
                return (row, sink) -> Numbers.intToIPv4Sink(sink, (int) value.get(row));
            default:
                throw new AssertionError(ColumnType.nameOf(type));
        }
    }

    @FunctionalInterface
    interface Argument {
        void put(int row, StringSink sink);
    }
}
