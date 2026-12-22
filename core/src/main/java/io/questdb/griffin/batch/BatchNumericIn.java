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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.bool.InDoubleFunctionFactory;
import io.questdb.griffin.engine.functions.bool.InLongFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.DirectLongHashSet;
import io.questdb.std.DoubleList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

final class BatchNumericIn {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final boolean floating = call.getOverload().getScalarLowering() == ScalarLowering.Operation.IN_DOUBLE;
        final int type = floating ? ColumnType.DOUBLE : ColumnType.LONG;
        final FixedWidthKernel key = owner.argument(call.argumentAt(0), type, input);
        final int count = call.getArgumentCount();
        boolean fixed = true;
        for (int i = 1; i < count; i++) {
            fixed &= (call.argumentAt(i).getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
        }
        if (fixed) {
            if (floating) {
                final DoubleKeys set = new DoubleKeys(count - 1);
                owner.prepare(call, 1, count, set::of);
                return row -> set.contains(key.getDouble(row)) ? 1 : 0;
            }
            final LongKeys set = new LongKeys(count - 1, 3, owner);
            owner.prepare(call, 1, count, (args, positions) -> {
                set.clear();
                for (int i = 1; i < count; i++) {
                    set.add(InLongFunctionFactory.parseValue(positions, args.getQuick(i), i));
                }
            });
            return row -> set.contains(key.get(row)) ? 1 : 0;
        }
        final ObjList<Element> elements = new ObjList<>();
        for (int i = 1; i < count; i++) {
            if (!floating && call.argumentAt(i) instanceof ConstantExpression) {
                int end = i + 1;
                while (end < count && call.argumentAt(end) instanceof ConstantExpression) {
                    end++;
                }
                final LongKeys run = new LongKeys(end - i, 2, owner);
                for (; i < end; i++) {
                    run.add(element(call.argumentAt(i), false, input, owner).get(0));
                }
                elements.add((row, n) -> run.contains(n));
                i--;
            } else {
                final FixedWidthKernel value = element(call.argumentAt(i), floating, input, owner);
                elements.add(floating ? (row, n) -> Numbers.equals(Double.longBitsToDouble(n), value.getDouble(row))
                        : (row, n) -> n == value.get(row));
            }
        }
        return row -> {
            final long n = key.get(row);
            for (int i = 0, len = elements.size(); i < len; i++) {
                if (elements.getQuick(i).matches(row, n)) {
                    return 1;
                }
            }
            return 0;
        };
    }

    /** An element of the list, whose text parses quietly as legacy's IN parses it. */
    private static FixedWidthKernel element(BoundExpression e, boolean floating, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int type = e.getDataType();
        final BatchConversions.Mode mode = ColumnType.isVarcharOrString(type) || type == ColumnType.SYMBOL ? BatchConversions.Mode.CAST : BatchConversions.Mode.IMPLICIT;
        return BatchConversions.of(e, floating ? ColumnType.DOUBLE : ColumnType.LONG, mode, input, owner);
    }

    private interface Element {
        boolean matches(int row, long value);
    }

    /** The values of a list that hold for an execution, which legacy's IN sorts and searches. */
    private static final class DoubleKeys {
        private final DoubleList values;
        private boolean hasNull;

        DoubleKeys(int count) {
            values = new DoubleList(count);
        }

        boolean contains(double key) {
            return InDoubleFunctionFactory.isIn(values, hasNull, key);
        }

        void of(ObjList<Function> args, IntList positions) throws SqlException {
            values.clear();
            hasNull = InDoubleFunctionFactory.parseToDouble(args, positions, values);
        }
    }

    private static final class LongKeys implements BatchKernel.State {
        private final DirectLongHashSet set;
        private long first;
        private long second;
        private int size;
        private LongList literals;

        LongKeys(int count, int threshold, BatchExpressionCompiler owner) {
            if (count < threshold) {
                set = null;
            } else {
                set = new DirectLongHashSet(count, DirectLongHashSet.DEFAULT_LOAD_FACTOR, MemoryTag.NATIVE_FUNC_RSS, Integer.MAX_VALUE, 0, false);
                owner.register(this);
            }
        }

        @Override
        public void cursorClosed() {
            if (set != null) {
                set.close();
            }
        }

        void add(long n) {
            if (set == null) {
                if (size++ == 0) {
                    first = n;
                } else {
                    second = n;
                }
            } else if (set.capacity() == 0) {
                if (literals == null) {
                    literals = new LongList();
                }
                literals.add(n);
            } else {
                set.add(n);
            }
        }

        void clear() {
            size = 0;
            if (set != null) {
                set.clear();
            }
        }

        boolean contains(long n) {
            return set == null ? size > 0 && n == first || size > 1 && n == second : set.contains(n);
        }

        @Override
        public void open(SymbolTableSource input, SqlExecutionContext context) {
            set.close();
            set.setMemoryTracker(context.getMemoryTracker());
            set.reopen();
            if (literals != null) {
                for (int i = 0, n = literals.size(); i < n; i++) {
                    set.add(literals.getQuick(i));
                }
            }
        }
    }
}
