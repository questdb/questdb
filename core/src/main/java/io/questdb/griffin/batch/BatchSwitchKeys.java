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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.Utf8SequenceIntHashMap;

import java.util.function.IntUnaryOperator;

final class BatchSwitchKeys implements BatchKernel.Bound, BatchKernel.Preparable, BatchKernel.State, SymbolTableSource {
    private final int inputColumn;
    private final BatchKernel key;
    private final int keyPosition;
    private final int keyType;
    private final BatchView keyValues = new BatchView(1, 1);
    private final ObjList<BatchExpression> equalities = new ObjList<>();
    private final IntList equalityBranches = new IntList();
    private final ObjList<BatchOperands.FunctionInput> whens = new ObjList<>();
    private final BatchOperands.FunctionInput symbolKey;
    private ObjList<BoundExpression> constants = new ObjList<>();
    private CharSequenceIntHashMap strings;
    private Utf8SequenceIntHashMap varchars;
    private SwitchFunctionFactory.LongKeyIndex numbers;
    private BatchOperands.Column numericInput;
    private TextOperands.Column textInput;
    private IntUnaryOperator lookup;
    private SymbolTableSource inputSymbols;
    private int nullOperandBranch = -1;
    private int nullText = -1;

    private BatchSwitchKeys(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression expression = call.argumentAt(0);
        keyPosition = expression.getPosition();
        keyType = expression.getDataType();
        inputColumn = owner.source(expression) == OperandSource.COLUMN ? input.getColumnIndexById(((ColumnExpression) expression).getColumnId()) : -1;
        if (keyType == ColumnType.NULL) {
            key = null;
            symbolKey = null;
        } else if (ColumnType.isVarcharOrString(keyType)) {
            key = owner.text(expression, input);
            symbolKey = null;
        } else if (keyType == ColumnType.SYMBOL) {
            symbolKey = owner.bindInput(expression);
            key = symbolKey;
        } else {
            // a key of any other value class, which the key column of its type holds
            key = owner.argumentValue(expression, input);
            symbolKey = null;
        }
    }

    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, BatchConditional.Arm arm, long nil) throws SqlException {
        final BatchSwitchKeys keys = new BatchSwitchKeys(call, input, owner);
        owner.register(keys);
        final int n = call.getArgumentCount();
        final int count = (n - 1) / 2;
        final ObjList<FixedWidthKernel> values = new ObjList<>(count);
        values.setPos(count);
        for (int i = 0; i < count; i++) {
            final BoundExpression when = call.argumentAt(2 * i + 1);
            keys.constants.add(when);
            keys.whens.add(owner.bindInput(when));
            values.setQuick(i, arm.read(call.argumentAt(2 * i + 2)));
        }
        final FixedWidthKernel otherwise = n % 2 == 0 ? arm.read(call.argumentAt(n - 1)) : row -> nil;
        return row -> {
            final int branch = keys.index(row);
            return branch < 0 ? otherwise.get(row) : values.getQuick(branch).get(row);
        };
    }

    static boolean direct(FunctionExpression call) {
        final int key = call.argumentAt(0).getDataType();
        final boolean text = ColumnType.isVarcharOrString(key) || key == ColumnType.SYMBOL;
        final int tag = ColumnType.tagOf(key);
        if (!text && !(tag >= ColumnType.BOOLEAN && tag <= ColumnType.DOUBLE || tag == ColumnType.IPv4)) {
            return false;
        }
        for (int i = 1; i < call.getArgumentCount() - 1; i += 2) {
            final BoundExpression when = call.argumentAt(i);
            final int type = when.getDataType();
            if (!(when instanceof ConstantExpression) || !(key == type
                    || text && (ColumnType.isVarcharOrString(type) || type == ColumnType.CHAR || type == ColumnType.NULL)
                    || integral(key) && (integral(type) || type == ColumnType.NULL))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void bind(BatchView input) {
        // the keys of a column operand are the input column itself
        if (keyType != ColumnType.NULL && inputColumn >= 0) {
            keyValues.getColumn(0).copyFrom(input.getColumn(inputColumn));
            keyValues.setRowCount(input.getRowCount());
            bindKey();
        }
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, equalities);
        equalities.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void cursorClosed() {
        Throwable failure = null;
        for (int i = 0; i < equalities.size(); i++) {
            failure = equalities.getQuick(i).release(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return inputColumn >= 0 ? inputSymbols.getSymbolTable(inputColumn) : (SymbolFunction) symbolKey.function;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return inputColumn >= 0 ? inputSymbols.newSymbolTable(inputColumn) : ((SymbolFunction) symbolKey.function).newSymbolTable();
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        inputSymbols = input;
        keyValues.open(context.getMemoryTracker());
        for (int i = 0; i < equalities.size(); i++) {
            equalities.getQuick(i).open(this, context);
        }
    }

    @Override
    public void prepare(BatchExpressionCompiler compiler) throws SqlException {
        final FunctionInstantiator instantiator = compiler.getInstantiator();
        final SqlExecutionContext context = compiler.getExecutionContext();
        if (keyType == ColumnType.NULL) {
            final int count = whens.size();
            final ObjList<Function> keys = new ObjList<>(count);
            final IntList positions = new IntList(count);
            for (int i = 0; i < count; i++) {
                keys.add(whens.getQuick(i).function);
                positions.add(constants.getQuick(i).getPosition());
            }
            nullOperandBranch = SwitchFunctionFactory.nullOperandBranch(keys, positions, context);
            constants = null;
            return;
        }
        final var config = context.getCairoEngine().getConfiguration();
        final OutputSchema schema = new OutputSchema().add(0, "key", keyType, true);
        final GenericRecordMetadata metadata = new GenericRecordMetadata().add(new TableColumnMetadata("key", keyType, IndexType.NONE, 0, false, null));
        for (int i = 0; i < whens.size(); i++) {
            final BoundExpression when = constants.getQuick(i);
            final int position = when.getPosition();
            final BatchOperands.FunctionInput slot = whens.getQuick(i);
            final Function normalized;
            try {
                normalized = SwitchFunctionFactory.getKey(keyType, slot.function, position, keyPosition, config, context);
            } catch (SqlException | ImplicitCastException e) {
                final Function value = slot.function;
                final FunctionExpression equality = BatchExpression.selectOverload(instantiator, when, keyType, ExpressionPlanData.EQUALITY, () -> {
                    final ObjList<Function> probes = new ObjList<>(2);
                    probes.add(FunctionResolver.createColumn(keyPosition, 0, metadata));
                    probes.add(value);
                    final IntList positions = new IntList(2);
                    positions.add(keyPosition);
                    positions.add(position);
                    final FunctionFactoryDescriptor factory = new FunctionResolver(config, context.getCairoEngine().getFunctionFactoryCache())
                            .selectOverload("=", position, probes, positions, context);
                    final ObjList<BoundExpression> args = new ObjList<>(2);
                    args.add(new ColumnExpression().of(0, keyType, keyPosition));
                    args.add(when);
                    return new FunctionExpression().of(factory, args, positions, ColumnType.BOOLEAN, 0, position);
                });
                final BatchExpression compare = BatchExpression.compile(equality, schema, metadata, instantiator, context);
                assert compare != null;
                try {
                    equalities.add(compare);
                } catch (Throwable failure) {
                    Misc.free(compare, failure);
                    throw failure;
                }
                equalityBranches.add(i);
                continue;
            }
            addKey(normalized, i);
            if (normalized != null) {
                slot.function = normalized;
            }
        }
        constants = null;
    }

    @Override
    public void release() {
        inputSymbols = null;
        keyValues.getColumn(0).ofAbsent();
        keyValues.release();
        if (textInput != null) {
            textInput.release();
        }
        if (numericInput != null) {
            numericInput.release();
        }
    }

    @Override
    public void toTop() {
        for (int i = 0; i < equalities.size(); i++) {
            equalities.getQuick(i).toTop();
        }
    }

    private void bindKey() {
        if (textInput != null) {
            textInput.bind(keyValues);
        }
        if (numericInput != null) {
            numericInput.bind(keyValues);
        }
        for (int i = 0; i < equalities.size(); i++) {
            equalities.getQuick(i).bind(keyValues);
        }
    }

    private static boolean integral(int type) {
        return type == ColumnType.BYTE || type == ColumnType.SHORT || type == ColumnType.INT || type == ColumnType.LONG
                || type == ColumnType.DATE || ColumnType.isTimestamp(type);
    }

    private int index(int row) {
        if (keyType == ColumnType.NULL) {
            return nullOperandBranch;
        }
        if (lookup == null && equalities.size() == 0) {
            return -1;
        }
        if (inputColumn < 0) {
            final ColumnBuffer buffer = keyValues.getBuffer(0, keyType);
            buffer.clear();
            key.append(row, buffer);
            buffer.publish(keyValues.getColumn(0), keyType == ColumnType.SYMBOL ? getSymbolTable(0) : null);
            keyValues.setRowCount(1);
            bindKey();
            row = 0;
        }
        final int keyed = lookup == null ? -1 : lookup.applyAsInt(row);
        for (int i = 0; i < equalities.size(); i++) {
            final int branch = equalityBranches.getQuick(i);
            if (keyed >= 0 && branch > keyed) {
                break;
            }
            if (equalities.getQuick(i).get(row) != 0) {
                return branch;
            }
        }
        return keyed;
    }

    private void addKey(Function value, int branch) {
        if (keyType == ColumnType.VARCHAR) {
            if (varchars == null) {
                varchars = new Utf8SequenceIntHashMap();
                textInput = TextOperands.keyColumn(keyType);
                lookup = row -> {
                    final Utf8Sequence actual = textInput.varchar(row, false);
                    return actual == null ? nullText : varchars.get(actual);
                };
            }
            if (value != null) {
                final Utf8Sequence literal = value.getVarcharA(null);
                if (literal == null) {
                    nullText = branch;
                } else {
                    varchars.put(literal, branch);
                }
            }
        } else if (keyType == ColumnType.STRING || keyType == ColumnType.SYMBOL) {
            if (strings == null) {
                strings = new CharSequenceIntHashMap();
                textInput = TextOperands.keyColumn(keyType);
                lookup = row -> {
                    final CharSequence actual = textInput.string(row, false);
                    return actual == null ? nullText : strings.get(actual);
                };
            }
            if (value != null) {
                final CharSequence literal = value.getStrA(null);
                if (literal == null) {
                    nullText = branch;
                } else {
                    strings.put(literal, branch);
                }
            }
        } else {
            if (numbers == null) {
                numbers = new SwitchFunctionFactory.LongKeyIndex(whens.size());
                numericInput = new BatchOperands.Column(0, keyType);
                lookup = keyType == ColumnType.FLOAT
                        ? row -> numbers.get(doubleBits(Float.intBitsToFloat((int) numericInput.get(row))))
                        : row -> numbers.get(BatchConditional.switchBits(numericInput.get(row), keyType));
            }
            if (value != null) {
                numbers.add(constantBits(value), branch);
            }
        }
    }

    private long constantBits(Function f) {
        return switch (ColumnType.tagOf(keyType)) {
            case ColumnType.BOOLEAN -> f.getBool(null) ? 1 : 0;
            case ColumnType.BYTE -> f.getByte(null);
            case ColumnType.SHORT -> f.getShort(null);
            case ColumnType.CHAR -> f.getChar(null);
            case ColumnType.INT, ColumnType.IPv4 -> f.getInt(null);
            case ColumnType.LONG -> f.getLong(null);
            case ColumnType.DATE -> f.getDate(null);
            case ColumnType.TIMESTAMP -> ColumnType.getTimestampDriver(keyType).from(f.getTimestamp(null), ColumnType.getTimestampType(f.getType()));
            case ColumnType.FLOAT, ColumnType.DOUBLE -> doubleBits(f.getDouble(null));
            default -> throw new AssertionError(keyType);
        };
    }

    private static long doubleBits(double value) {
        return value == 0 ? 0 : Double.doubleToLongBits(value);
    }
}
