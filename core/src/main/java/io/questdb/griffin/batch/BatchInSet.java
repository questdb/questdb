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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.InCharFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InIPv4FunctionFactory;
import io.questdb.griffin.engine.functions.bool.InLong256FunctionFactory;
import io.questdb.griffin.engine.functions.bool.InStrFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InUuidFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InVarcharFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.Long256HashSet;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongLongHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Utf8SequenceHashSet;
import io.questdb.std.Uuid;

final class BatchInSet {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int count = call.getArgumentCount();
        if (count == 1) {
            return row -> 0;
        }
        final BoundExpression arg = call.argumentAt(0);
        final BatchExpressionCompiler.Preparation initialize;
        final FixedWidthKernel predicate;
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        switch (operation) {
            case IN_TIMESTAMP, IN_TIMESTAMP_INTERVAL -> {
                return BatchTimestampIn.compile(call, input, owner);
            }
            case IN_SYMBOL_CURSOR -> {
                return BatchSymbolIn.cursor(call, input, owner);
            }
            case IN_DOUBLE, IN_LONG -> {
                return BatchNumericIn.compile(call, input, owner);
            }
            case IN_CHAR -> {
                final IntHashSet set = new IntHashSet(count);
                final FixedWidthKernel value = owner.argument(arg, ColumnType.CHAR, input);
                predicate = row -> set.contains((int) value.get(row)) ? 1 : 0;
                initialize = (args, positions) -> {
                    set.clear();
                    for (int i = 1; i < count; i++) {
                        InCharFunctionFactory.addCharToSet(set, args.getQuick(i), positions.getQuick(i));
                    }
                };
            }
            case IN_IPV4 -> {
                final LongHashSet set = InIPv4FunctionFactory.makeIPv4HashSet(count);
                final FixedWidthKernel value = owner.argument(arg, ColumnType.IPv4, input);
                predicate = row -> set.contains((int) value.get(row)) ? 1 : 0;
                initialize = (args, positions) -> {
                    set.clear();
                    for (int i = 1; i < count; i++) {
                        InIPv4FunctionFactory.addIPv4ToSet(args.getQuick(i), positions.getQuick(i), set);
                    }
                };
            }
            case IN_LONG256 -> {
                final Long256HashSet set = new Long256HashSet(count, 0.6);
                final Long256Impl parsed = new Long256Impl();
                final Long256Kernel value = owner.long256(arg, input);
                predicate = row -> set.contains(value.long256(row, false)) ? 1 : 0;
                initialize = (args, positions) -> {
                    set.clear();
                    for (int i = 1; i < count; i++) {
                        final Function f = args.getQuick(i);
                        switch (ColumnType.tagOf(f.getType())) {
                            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> {
                                final long bits = f.getLong(null);
                                if (bits == Numbers.LONG_NULL) {
                                    set.add(Long256Impl.NULL_LONG256);
                                } else {
                                    parsed.setAll(bits, 0, 0, 0);
                                    set.add(parsed);
                                }
                            }
                            default -> InLong256FunctionFactory.addToSet(f, positions.getQuick(i), set, parsed);
                        }
                    }
                };
            }
            case IN_UUID -> {
                final LongLongHashSet set = InUuidFunctionFactory.makeUUIDHashSet(count);
                final Value128Kernel value = owner.value128(arg, input);
                predicate = row -> {
                    final long lo = value.lo(row);
                    final long hi = value.hi(row);
                    return (Uuid.isNull(lo, hi) ? set.hasNull() : set.contains(lo, hi)) ? 1 : 0;
                };
                initialize = (args, positions) -> {
                    set.clear();
                    for (int i = 1; i < count; i++) {
                        InUuidFunctionFactory.addUUIDToSet(args.getQuick(i), positions.getQuick(i), set);
                    }
                };
            }
            case IN_STR, IN_SYMBOL -> {
                final CharSequenceHashSet set = new CharSequenceHashSet();
                final TextKernel value = owner.text(arg, input);
                if (operation == ScalarLowering.Operation.IN_STR) {
                    predicate = row -> set.contains(value.string(row, false)) ? 1 : 0;
                    initialize = (args, positions) -> InStrFunctionFactory.parseToString(args, positions, set);
                } else {
                    final BatchSymbolIn symbols = new BatchSymbolIn(value, set, owner);
                    predicate = symbols;
                    initialize = (args, positions) -> {
                        set.clear();
                        for (int i = 1; i < count; i++) {
                            final Function f = args.getQuick(i);
                            if (!f.isConstant() && !ColumnType.isVarcharOrString(f.getType()) && f.getType() != ColumnType.SYMBOL
                                    && f.getType() != ColumnType.CHAR && f.getType() != ColumnType.NULL) {
                                throw SqlException.inconvertibleTypes(positions.getQuick(i), f.getType(), ColumnType.nameOf(f.getType()),
                                        ColumnType.SYMBOL, ColumnType.nameOf(ColumnType.SYMBOL));
                            }
                            set.add(InSymbolFunctionFactory.valueText(f, Misc.getThreadLocalSink()));
                        }
                    };
                }
            }
            case IN_VARCHAR -> {
                final Utf8SequenceHashSet set = new Utf8SequenceHashSet();
                final TextKernel value = owner.text(arg, input);
                predicate = row -> set.contains(value.varchar(row, false)) ? 1 : 0;
                initialize = (args, positions) -> InVarcharFunctionFactory.parseToVarchar(args, positions, set);
            }
            default -> throw new AssertionError(operation);
        }
        owner.prepare(call, 1, count, initialize);
        return predicate;
    }
}
