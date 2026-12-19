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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.bool.InTimestampTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.CompiledTickExpression;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;


final class BatchTimestampIn {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression left = call.argumentAt(0);
        final FixedWidthKernel key = owner.timestamp(left, input);
        final int keyType = left.getDataType();
        final int timestampType = ColumnType.getImplicitTimestampType(keyType);
        final int effectiveKeyType = keyType == ColumnType.DATE ? ColumnType.DATE : timestampType;
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final int count = call.getArgumentCount();
        final BoundExpression right = call.argumentAt(1);
        if (count == 2 && ColumnType.isInterval(right.getDataType())) {
            return interval(key, right, driver, input, owner);
        }
        final boolean isLenient = call.getOverload().getImplementation() instanceof InTimestampTimestampFunctionFactory factory
                && factory.getPolicyVariant() == factory;
        if (IntervalSearch.isSingleIntervalText(count, right.getDataType())) {
            return textInterval(call, key, effectiveKeyType, timestampType, driver, isLenient, input, owner);
        }
        boolean constant = true;
        boolean fixed = true;
        for (int i = 1; i < count; i++) {
            final BoundExpression arg = call.argumentAt(i);
            final int flags = arg.getFunctionFlags();
            constant &= (flags & BoundExpression.CONSTANT) != 0;
            fixed &= (flags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 && owner.isRowIndependent(arg);
        }
        final CairoConfiguration configuration = owner.getConfiguration();
        final InTimestampTimestampFunctionFactory.TextElementReader reader = new InTimestampTimestampFunctionFactory.TextElementReader();
        if (fixed) {
            final LongList list = new LongList(count);
            final boolean parseIntervals = constant;
            final boolean[] intervals = {false};
            owner.prepare(call, 1, count, (args, positions) -> {
                list.clear();
                if (parseIntervals) {
                    intervals[0] = InTimestampTimestampFunctionFactory.parseElements(effectiveKeyType, args, positions, configuration, list, reader);
                } else {
                    for (int i = 1; i < count; i++) {
                        final Function arg = args.getQuick(i);
                        if (arg instanceof IntervalTextConstant text) {
                            list.add(text.getIntervalSearch().getIntervals());
                        } else {
                            InTimestampTimestampFunctionFactory.addElement(
                                    list, arg, null, effectiveKeyType, configuration, positions.getQuick(i), isLenient, reader);
                        }
                    }
                    IntervalUtils.sortAndUnionInPlace(list, 0);
                    intervals[0] = true;
                }
            });
            return row -> {
                final long n = key.get(row);
                return (intervals[0] ? IntervalUtils.isInIntervals(list, n) : list.binarySearch(n, Vect.BIN_SEARCH_SCAN_UP) >= 0) ? 1 : 0;
            };
        }
        final LongList elementIntervals = new LongList();
        final ObjList<BatchOperands.FunctionInput> execInputs = new ObjList<>();
        final ObjList<Function> execConstants = new ObjList<>();
        final IntList execPositions = new IntList();
        final ObjList<Element> elements = new ObjList<>(count - 1);
        final LongList matched = new LongList();
        for (int i = 0; i < count - 1; i++) {
            final BoundExpression e = call.argumentAt(i + 1);
            final int type = e.getDataType();
            final int position = call.getArgumentPosition(i + 1);
            if (e instanceof ConstantExpression c && c.getIntervalSearch() != null) {
                elementIntervals.add(c.getIntervalSearch().getIntervals());
            } else if ((e.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0 && owner.isRowIndependent(e)) {
                if (e instanceof ConstantExpression c) {
                    execInputs.add(null);
                    execConstants.add(FunctionInstantiator.constantFunction(c));
                } else {
                    execInputs.add(owner.bindInput(e));
                    execConstants.add(null);
                }
                execPositions.add(position);
            } else if (ColumnType.isVarcharOrString(type) || type == ColumnType.SYMBOL) {
                final TextKernel text = owner.text(e, input);
                elements.add((row, n) -> {
                    matched.clear();
                    final CharSequence s = text.string(row, false);
                    try {
                        reader.read(effectiveKeyType, configuration, s, position, matched);
                    } catch (SqlException | ImplicitCastException err) {
                        if (!isLenient) {
                            throw ImplicitCastException.inconvertibleValue(s, type, effectiveKeyType).position(position);
                        }
                        return n == Numbers.LONG_NULL;
                    }
                    return IntervalUtils.isInIntervals(matched, n);
                });
            } else if (ColumnType.isTimestamp(type)) {
                final FixedWidthKernel value = owner.value(e, input);
                elements.add((row, n) -> InTimestampTimestampFunctionFactory.isValueEqual(value.get(row), type, n, driver));
            } else if (type == ColumnType.DATE) {
                final FixedWidthKernel value = owner.value(e, input);
                elements.add((row, n) -> driver.fromDate(value.get(row)) == n);
            } else {
                final FixedWidthKernel value = owner.argument(e, ColumnType.LONG, input);
                elements.add((row, n) -> value.get(row) == n);
            }
        }
        IntervalUtils.sortAndUnionInPlace(elementIntervals, 0);
        final LongList fixedRanges;
        if (execPositions.size() > 0) {
            final LongList executionIntervals = new LongList();
            owner.onOpen((symbols, context) -> {
                executionIntervals.clear();
                executionIntervals.add(elementIntervals);
                for (int j = 0, m = execPositions.size(); j < m; j++) {
                    final BatchOperands.FunctionInput inputSlot = execInputs.getQuick(j);
                    final Function fn = inputSlot != null ? inputSlot.function : execConstants.getQuick(j);
                    InTimestampTimestampFunctionFactory.addElement(
                            executionIntervals, fn, null, effectiveKeyType, configuration, execPositions.getQuick(j), isLenient, reader);
                }
                IntervalUtils.sortAndUnionInPlace(executionIntervals, 0);
            });
            fixedRanges = executionIntervals;
        } else {
            fixedRanges = elementIntervals;
        }
        return row -> {
            final long n = key.get(row);
            if (IntervalUtils.isInIntervals(fixedRanges, n)) {
                return 1;
            }
            for (int i = 0, m = elements.size(); i < m; i++) {
                if (elements.getQuick(i).matches(row, n)) {
                    return 1;
                }
            }
            return 0;
        };
    }

    private static FixedWidthKernel interval(FixedWidthKernel key, BoundExpression right, TimestampDriver driver, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        if (right instanceof ConstantExpression || owner.source(right) == OperandSource.COLUMN) {
            final IntervalKernel read = owner.interval(right, input);
            final int type = right.getDataType();
            return row -> {
                final long n = key.get(row);
                if (n == Numbers.LONG_NULL) {
                    return 0;
                }
                final Interval interval = read.interval(row);
                return !Interval.NULL.equals(interval) && driver.inInterval(n, type, interval) ? 1 : 0;
            };
        }
        // the interval of a function, a bind variable's included, initializes in the precision of the key
        final BatchOperands.FunctionInput reader = owner.bindInput(right);
        reader.intervalTimestampType = driver.getTimestampType();
        return row -> {
            final long n = key.get(row);
            if (n == Numbers.LONG_NULL) {
                return 0;
            }
            final Interval bounds = reader.function.getInterval(reader.record(row));
            return !Interval.NULL.equals(bounds) && driver.inInterval(n, reader.function.getType(), bounds) ? 1 : 0;
        };
    }

    private static FixedWidthKernel textInterval(
            FunctionExpression call,
            FixedWidthKernel key,
            int keyType,
            int timestampType,
            TimestampDriver driver,
            boolean isLenient,
            OutputSchema input,
            BatchExpressionCompiler owner
    ) throws SqlException {
        final BoundExpression right = call.argumentAt(1);
        final int position = right.getPosition();
        final LongList ranges = new LongList();
        final StringSink sink = new StringSink();
        final CairoConfiguration configuration = owner.getConfiguration();
        if (right instanceof ConstantExpression constant) {
            final IntervalSearch search = constant.getIntervalSearch();
            if (search != null) {
                final CompiledTickExpression ticks = search.getCompiledExpr();
                if (ticks != null) {
                    owner.onOpen((symbols, context) -> {
                        ranges.clear();
                        ticks.evaluate(ranges, context.getNow(timestampType));
                    });
                    return row -> IntervalUtils.isInIntervals(ranges, key.get(row)) ? 1 : 0;
                }
                final LongList staticRanges = search.getIntervals();
                return row -> IntervalUtils.isInIntervals(staticRanges, key.get(row)) ? 1 : 0;
            }
            final CharSequence s = FunctionInstantiator.constantFunction(constant).getStrA(null);
            if (s != null && InTimestampTimestampFunctionFactory.containsDateVariable(s)) {
                final CompiledTickExpression ticks = IntervalUtils.compileTickExpr(driver, configuration, s, 0, s.length(), position, keyType);
                owner.onOpen((symbols, context) -> {
                    ranges.clear();
                    ticks.evaluate(ranges, context.getNow(timestampType));
                });
            } else {
                final ComparedInstant instant = new ComparedInstant();
                try {
                    IntervalSearch.parseIntervals(keyType, configuration, s, position, instant, ranges, sink);
                } catch (SqlException e) {
                    if (!isLenient) {
                        throw e;
                    }
                    ranges.clear();
                    IntervalSearch.parseIntervals(keyType, configuration, null, position, instant, ranges, sink);
                }
            }
            return row -> IntervalUtils.isInIntervals(ranges, key.get(row)) ? 1 : 0;
        }
        final ComparedInstant instant = new ComparedInstant();
        if ((right.getFunctionFlags() & (BoundExpression.RUNTIME_CONSTANT | BoundExpression.CONSTANT)) != 0 && owner.isRowIndependent(right)) {
            owner.prepare(call, 1, 2, (values, positions) -> {
                final Function intervals = values.getQuick(1);
                final int type = intervals.getType();
                if (!ColumnType.isVarcharOrString(type)) {
                    throw SqlException.$(position, "unsupported bind variable type [").put(ColumnType.nameOf(type)).put("] expected one of [STRING or VARCHAR]");
                }
                ranges.clear();
                try {
                    IntervalSearch.parseIntervals(keyType, configuration, intervals.getStrA(null), position, instant, ranges, sink);
                } catch (SqlException e) {
                    if (!isLenient) {
                        throw e;
                    }
                    ranges.clear();
                    IntervalSearch.parseIntervals(keyType, configuration, null, position, instant, ranges, sink);
                }
            });
            return row -> IntervalUtils.isInIntervals(ranges, key.get(row)) ? 1 : 0;
        }
        final TextKernel text = owner.text(right, input);
        return row -> {
            ranges.clear();
            try {
                IntervalSearch.parseIntervals(keyType, configuration, text.string(row, false), 0, instant, ranges, sink);
            } catch (SqlException ignored) {
                return 0;
            }
            return IntervalUtils.isInIntervals(ranges, key.get(row)) ? 1 : 0;
        };
    }

    private interface Element {
        boolean matches(int row, long value);
    }
}
