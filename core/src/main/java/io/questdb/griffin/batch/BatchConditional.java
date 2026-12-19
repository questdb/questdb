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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.conditional.CaseCommon;
import io.questdb.griffin.engine.functions.conditional.DoubleKeyIndex;
import io.questdb.griffin.engine.functions.conditional.PivotSnapFunctionFactory;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Utf8SequenceIntHashMap;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;

final class BatchConditional {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        final int type = call.getDataType();
        final int n = call.getArgumentCount();
        final long nil = FixedBits.nullOf(type);
        if (operation == ScalarLowering.Operation.NULLIF) {
            final FixedWidthKernel a = argument(call.argumentAt(0), type, input, owner, false);
            final FixedWidthKernel b = argument(call.argumentAt(1), type, input, owner, false);
            if (type == ColumnType.DOUBLE) {
                return row -> {
                    final long bits = a.get(row);
                    return Numbers.equals(Double.longBitsToDouble(bits), Double.longBitsToDouble(b.get(row))) ? nil : bits;
                };
            }
            return row -> {
                final long x = a.get(row);
                return x == b.get(row) ? nil : x;
            };
        }
        if (operation == ScalarLowering.Operation.COALESCE) {
            if (type == ColumnType.BOOLEAN || type == ColumnType.BYTE || type == ColumnType.SHORT || type == ColumnType.CHAR) {
                return argument(call.argumentAt(0), type, input, owner, true);
            }
            final ObjList<FixedWidthKernel> values = new ObjList<>(n);
            for (int i = 0; i < n; i++) {
                values.add(argument(call.argumentAt(i), type, input, owner, true));
            }
            return row -> {
                for (int i = 0; i < n; i++) {
                    final long x = values.getQuick(i).get(row);
                    if (n == 2 && i == 1 || present(x, type, nil)) {
                        return x;
                    }
                }
                return nil;
            };
        }
        return choose(call, input, owner, e -> argument(e, type, input, owner, true), nil);
    }

    static FixedWidthKernel pivotSnap(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean isFloat = ColumnType.tagOf(call.getDataType()) == ColumnType.FLOAT;
        final FixedWidthKernel key = owner.value(call.argumentAt(0), input);
        final DoubleKeyIndex index = new DoubleKeyIndex();
        owner.prepare(call, 1, call.getArgumentCount(), (values, positions) -> PivotSnapFunctionFactory.populateIndex(index, values, positions, isFloat));
        if (isFloat) {
            return row -> {
                final int bits = (int) key.get(row);
                final int matched = index.indexOf(Float.intBitsToFloat(bits));
                return matched > -1 ? Float.floatToRawIntBits((float) index.getKey(matched)) : bits;
            };
        }
        return row -> {
            final long bits = key.get(row);
            final int matched = index.indexOf(Double.longBitsToDouble(bits));
            return matched > -1 ? Double.doubleToRawLongBits(index.getKey(matched)) : bits;
        };
    }

    static FixedWidthKernel choose(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, Arm arm, long nil) throws SqlException {
        if (call.getOverload().getScalarLowering() == ScalarLowering.Operation.SWITCH) {
            return switchValue(call, input, owner, arm, nil);
        }
        final int n = call.getArgumentCount();
        final int count = n / 2;
        final ObjList<FixedWidthKernel> conditions = new ObjList<>(count);
        final ObjList<FixedWidthKernel> values = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            conditions.add(owner.argument(call.argumentAt(i * 2), ColumnType.BOOLEAN, input));
            values.add(arm.read(call.argumentAt(i * 2 + 1)));
        }
        final FixedWidthKernel otherwise = n % 2 != 0 ? arm.read(call.argumentAt(n - 1)) : new BatchOperands.Constant(nil);
        return row -> {
            for (int i = 0; i < count; i++) {
                if (conditions.getQuick(i).get(row) != 0) {
                    return values.getQuick(i).get(row);
                }
            }
            return otherwise.get(row);
        };
    }

    /**
     * Reads a value of the call in its type: the values of a CASE, a SWITCH or a COALESCE through the cast legacy's
     * {@link CaseCommon} registers for a pair of types, and otherwise, as NULLIF's, through the getter of the type. A
     * timestamp converts to the precision of the call.
     */
    private static FixedWidthKernel argument(BoundExpression e, int type, OutputSchema input, BatchExpressionCompiler owner,
                                             boolean isChosen) throws SqlException {
        final BatchConversions.Mode mode;
        if (isChosen && CaseCommon.hasCastFactory(e.getDataType(), type)) {
            mode = BatchConversions.Mode.CAST;
        } else {
            mode = ColumnType.isTimestamp(type) ? BatchConversions.Mode.COMPARE : BatchConversions.Mode.IMPLICIT;
        }
        return BatchConversions.of(e, type, mode, input, owner);
    }

    private static boolean present(long x, int type, long nil) {
        return switch (type) {
            case ColumnType.FLOAT -> Numbers.isFinite(Float.intBitsToFloat((int) x));
            case ColumnType.DOUBLE -> Numbers.isFinite(Double.longBitsToDouble(x));
            default -> x != nil;
        };
    }

    static long switchBits(long raw, int type) {
        return switch (type) {
            case ColumnType.FLOAT -> {
                final float f = Float.intBitsToFloat((int) raw);
                yield f == 0 ? 0 : Float.floatToIntBits(f);
            }
            case ColumnType.DOUBLE -> {
                final double d = Double.longBitsToDouble(raw);
                yield d == 0 ? 0 : Double.doubleToLongBits(d);
            }
            default -> raw;
        };
    }

    private static FixedWidthKernel switchValue(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, Arm arm, long nil) throws SqlException {
        final int n = call.getArgumentCount();
        final int branches = (n - 1) / 2;
        final BoundExpression key = call.argumentAt(0);
        final int keyType = key.getDataType();
        if (!BatchSwitchKeys.direct(call)) {
            return BatchSwitchKeys.compile(call, input, owner, arm, nil);
        }
        final boolean utf8 = keyType == ColumnType.VARCHAR;
        final boolean text = utf8 || keyType == ColumnType.STRING || keyType == ColumnType.SYMBOL;
        final boolean bool = keyType == ColumnType.BOOLEAN;
        final Utf8SequenceIntHashMap bytes = utf8 ? new Utf8SequenceIntHashMap(branches) : null;
        final CharSequenceIntHashMap chars = text && !utf8 ? new CharSequenceIntHashMap(branches) : null;
        final SwitchFunctionFactory.LongKeyIndex numbers = text ? null : new SwitchFunctionFactory.LongKeyIndex(branches);
        final boolean[] live = new boolean[branches];
        int nullBranch = -1;
        for (int j = 0; j < branches; j++) {
            final ConstantExpression c = (ConstantExpression) call.argumentAt(1 + j * 2);
            if (text) {
                final CharSequence s = c.getDataType() == ColumnType.CHAR && c.getLongValue() != 0 ? Character.toString((char) c.getLongValue()) : c.getText();
                if (s == null) {
                    if (nullBranch >= 0) {
                        live[nullBranch] = false;
                    }
                    nullBranch = j;
                } else if (utf8) {
                    bytes.put(new Utf8String(s), j);
                } else {
                    chars.put(s, j);
                }
            } else {
                final long bits;
                if (keyType != c.getDataType()) {
                    try (Function literal = FunctionInstantiator.constantFunction(c);
                         Function converted = SwitchFunctionFactory.getIntegralKey(keyType, c.getDataType(), literal.getLong(null))) {
                        if (converted == null) {
                            continue;
                        }
                        bits = keyType == ColumnType.INT ? converted.getInt(null) : converted.getLong(null);
                    }
                } else {
                    bits = switchBits(c.getLongValue(), keyType);
                }
                numbers.add(bits, j);
            }
            live[j] = true;
        }
        final FixedWidthKernel booleanKey = bool ? owner.value(key, input) : null;
        final ObjList<FixedWidthKernel> values = new ObjList<>(branches + 1);
        values.setPos(branches + 1);
        final boolean hasElse = n % 2 == 0 && (!bool || branches < 2);
        if (bool && hasElse) {
            values.setQuick(branches, arm.read(call.argumentAt(n - 1)));
        }
        for (int j = 0; j < branches; j++) {
            if (live[j] && (j != nullBranch || !text)) {
                values.setQuick(j, arm.read(call.argumentAt(j * 2 + 2)));
            }
        }
        if (nullBranch >= 0) {
            values.setQuick(nullBranch, arm.read(call.argumentAt(nullBranch * 2 + 2)));
        }
        if (!bool || !hasElse) {
            values.setQuick(branches, hasElse ? arm.read(call.argumentAt(n - 1)) : new BatchOperands.Constant(nil));
        }
        final FixedWidthKernel lookup;
        if (text) {
            final TextKernel operand = owner.text(key, input);
            final int whenNull = nullBranch;
            lookup = utf8 ? row -> {
                final Utf8Sequence s = operand.varchar(row, false);
                return s == null ? whenNull : bytes.get(s);
            } : row -> {
                final CharSequence s = operand.string(row, false);
                return s == null ? whenNull : chars.get(s);
            };
        } else {
            final FixedWidthKernel value = bool ? booleanKey : owner.value(key, input);
            lookup = row -> numbers.get(switchBits(value.get(row), keyType));
        }
        return row -> {
            final int j = (int) lookup.get(row);
            return values.getQuick(j < 0 ? branches : j).get(row);
        };
    }

    @FunctionalInterface
    interface Arm {
        FixedWidthKernel read(BoundExpression expression) throws SqlException;
    }
}
