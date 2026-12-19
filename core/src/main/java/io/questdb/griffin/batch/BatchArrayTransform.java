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
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DerivedArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.arr.DoubleArrayParser;
import io.questdb.cairo.arr.NoopArrayWriteState;
import io.questdb.cairo.arr.SingleElementDoubleArray;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.array.AbstractDoubleArrayElemFunction;
import io.questdb.griffin.engine.functions.array.DoubleArrayCumSumFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayFlattenFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayMath;
import io.questdb.griffin.engine.functions.array.DoubleArrayReverseFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayRoundFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayShiftFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArraySortFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleMatrixMultiplyFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleNegArrayFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastDoubleArrayToDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;

import java.util.function.IntFunction;
import java.util.function.IntSupplier;

final class BatchArrayTransform implements ArrayKernel, BatchKernel.State {
    private final CairoConfiguration configuration;
    private final int position;
    private final int type;
    private int assignedType = ColumnType.UNDEFINED;
    private ObjList<DerivedArrayView> borrowed;
    private IntFunction<ArrayView> compute;
    private IntSupplier dynamicType;
    private ObjList<ArrayView> elementInputs;
    private AbstractDoubleArrayElemFunction elementKernel;
    int indexPrefix;
    private DirectArray out;
    private MemoryTracker tracker;

    private BatchArrayTransform(FunctionExpression call, BatchExpressionCompiler owner) throws SqlException {
        this.type = call.getDataType();
        this.position = call.getPosition();
        this.configuration = owner.getConfiguration();
        owner.register(this);
    }

    static BatchArrayTransform compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == ScalarLowering.Operation.ARRAY_ELEMENTWISE) {
            return elementwise(call, input, owner, (AbstractDoubleArrayElemFunction.Factory) call.getOverload().getImplementation());
        }
        if (operation == ScalarLowering.Operation.ARRAY_LITERAL || operation == ScalarLowering.Operation.ARRAY_BUILD) {
            final BatchArrayTransform literal = new BatchArrayTransform(call, owner);
            literal.compute = operation == ScalarLowering.Operation.ARRAY_LITERAL ? BatchArrayLiteral.compile(call, input, owner, literal::out)
                    : BatchArrayBuild.compile(call, input, owner, literal::out);
            return literal;
        }
        if (operation == ScalarLowering.Operation.ARRAY_SUBSCRIPT) {
            final BatchArraySubscript subscript = BatchArraySubscript.compile(call, input, owner);
            final BatchArrayTransform result = new BatchArrayTransform(call, owner);
            final DerivedArrayView view = result.newView();
            result.compute = row -> subscript.slice(row, view);
            result.indexPrefix = subscript.indexPrefix();
            return result;
        }
        if (operation == ScalarLowering.Operation.CAST) {
            return cast(call, input, owner);
        }
        final DoubleArrayMath math = switch (operation) {
            case ARRAY_ADD -> DoubleArrayMath.ADD;
            case ARRAY_SUB -> DoubleArrayMath.SUB;
            case ARRAY_MUL -> DoubleArrayMath.MUL;
            case ARRAY_DIV -> DoubleArrayMath.DIV;
            default -> null;
        };
        if (math == null) {
            return transform(operation, call, input, owner);
        }
        final BatchArrayTransform result = new BatchArrayTransform(call, owner);
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        final boolean first = !FunctionFactoryDescriptor.isArray(call.getOverload().getArgTypeWithFlags(0));
        final boolean both = !first && FunctionFactoryDescriptor.isArray(call.getOverload().getArgTypeWithFlags(1));
        final ArrayKernel array = owner.array(first ? right : left, input);
        if (both) {
            final ArrayKernel second = owner.array(right, input);
            final DerivedArrayView leftView = result.newView();
            final DerivedArrayView rightView = result.newView();
            final int position = left.getPosition();
            result.dynamicType = () -> ResultTypes.doubleArrayBroadcast(array.type(), second.type());
            result.compute = row -> math.binary(array.array(row), second.array(row), result.out(), leftView, rightView, result.type(), position);
        } else {
            final FixedWidthKernel scalar = owner.argument(first ? left : right, ColumnType.DOUBLE, input);
            result.dynamicType = array::type;
            result.compute = row -> {
                final ArrayView value = array.array(row);
                return value.isNull() ? value : math.scalar(value, Double.longBitsToDouble(scalar.get(row)), first, result.out());
            };
        }
        result.bindAssignedType(owner);
        return result;
    }

    static TextKernel text(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final ArrayKernel array = owner.array(call.argumentAt(0), input);
        if (call.getDataType() == ColumnType.STRING) {
            return new Utf16Result() {
                @Override
                public CharSequence string(int row, boolean secondary) {
                    final ArrayView value = array.array(row);
                    if (value.isNull()) {
                        return null;
                    }
                    final StringSink sink = sink(secondary);
                    sink.clear();
                    ArrayTypeDriver.arrayToJson(value, sink, NoopArrayWriteState.INSTANCE);
                    return sink;
                }
            };
        }
        return new Utf8Result() {
            @Override
            public Utf8Sequence varchar(int row, boolean secondary) {
                final ArrayView value = array.array(row);
                if (value.isNull()) {
                    return null;
                }
                final Utf8StringSink sink = sink(secondary);
                sink.clear();
                ArrayTypeDriver.arrayToJson(value, sink, NoopArrayWriteState.INSTANCE);
                return sink;
            }
        };
    }

    private static BatchArrayTransform elementwise(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner,
                                                   AbstractDoubleArrayElemFunction.Factory factory) throws SqlException {
        final int n = call.getArgumentCount();
        final int position = call.getPosition();
        if (n < 2) {
            throw SqlException.position(position).put(call.getName()).put(" requires at least 2 arguments");
        }
        final ObjList<ArrayKernel> inputs = new ObjList<>(n);
        final IntList types = new IntList(n);
        final ObjList<ArrayView> views = new ObjList<>(n);
        views.setPos(n);
        for (int i = 0; i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            final int type = arg.getDataType();
            if (!ColumnType.isArray(type) || ColumnType.decodeArrayElementType(type) != ColumnType.DOUBLE) {
                throw SqlException.$(arg.getPosition(), "expected DOUBLE[] argument");
            }
            inputs.add(owner.array(arg, input));
            types.add(type);
        }
        final int initialType = ResultTypes.doubleArrayElementwise(types);
        if (initialType == ColumnType.UNDEFINED) {
            throw SqlException.$(position, "dimension mismatch");
        }
        final BatchArrayTransform result = new BatchArrayTransform(call, owner);
        result.elementInputs = views;
        result.dynamicType = () -> result.elementKernel == null ? initialType : result.elementKernel.getType();
        owner.onOpen((symbols, context) -> {
            for (int i = 0; i < n; i++) {
                types.setQuick(i, inputs.getQuick(i).type());
            }
            final int type = ResultTypes.doubleArrayElementwise(types);
            if (type == ColumnType.UNDEFINED) {
                throw SqlException.$(position, "dimension mismatch");
            }
            final int resolved = ColumnType.isArrayWithWeakDims(type) && result.assignedType != ColumnType.UNDEFINED ? result.assignedType : type;
            result.elementKernel = factory.newKernel(result.configuration, position, resolved, result.tracker);
        });
        result.compute = row -> {
            for (int i = 0; i < n; i++) {
                views.setQuick(i, inputs.getQuick(i).array(row));
            }
            return result.elementKernel.compute(views);
        };
        result.bindAssignedType(owner);
        return result;
    }

    private static BatchArrayTransform cast(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final int dims = ColumnType.decodeWeakArrayDimensionality(call.getDataType());
        final BoundExpression arg = call.argumentAt(0);
        final BatchArrayTransform result = new BatchArrayTransform(call, owner);
        final int declared = call.getOverload().getArgTypeWithFlags(0);
        switch (FunctionFactoryDescriptor.isArray(declared) ? ColumnType.ARRAY : FunctionFactoryDescriptor.toTypeTag(declared)) {
            case ColumnType.DOUBLE -> {
                if (dims < 1) {
                    throw SqlException.$(call.argumentAt(1).getPosition(), "cannot cast double to array with unknown number of dimensions");
                }
                final FixedWidthKernel value = owner.argument(arg, ColumnType.DOUBLE, input);
                final SingleElementDoubleArray array = new SingleElementDoubleArray(dims);
                result.compute = row -> {
                    final double number = Double.longBitsToDouble(value.get(row));
                    if (Numbers.isNull(number)) {
                        return ArrayConstant.NULL;
                    }
                    array.of(number);
                    return array;
                };
            }
            case ColumnType.STRING -> {
                if (dims < 1) {
                    throw SqlException.$(call.argumentAt(1).getPosition(), "cannot cast string to array with unknown number of dimensions");
                }
                final TextKernel text = owner.text(arg, input);
                final DoubleArrayParser parser = new DoubleArrayParser();
                result.compute = row -> {
                    final CharSequence str = text.string(row, false);
                    if (str == null || str.length() == 0) {
                        return ArrayConstant.NULL;
                    }
                    try {
                        parser.of(str, dims);
                    } catch (IllegalArgumentException invalid) {
                        parser.of(null);
                    }
                    return parser;
                };
            }
            case ColumnType.ARRAY -> {
                if (dims < 1) {
                    throw SqlException.$(call.getPosition(), "cannot cast array to array with unknown number of dimensions");
                }
                final ArrayKernel source = owner.array(arg, input);
                final int target = call.getDataType();
                final int pos = call.getPosition();
                final int argPos = arg.getPosition();
                CastDoubleArrayToDoubleArrayFunctionFactory.validateDimensions(source.type(), target, pos);
                owner.onOpen((symbols, context) -> CastDoubleArrayToDoubleArrayFunctionFactory.validateDimensions(source.type(), target, argPos));
                final DerivedArrayView view = result.newView();
                result.compute = row -> CastDoubleArrayToDoubleArrayFunctionFactory.cast(source.array(row), view, target, argPos);
            }
            // an array casts from a DOUBLE, a STRING or an array
            default -> throw new AssertionError("no batch cast of " + ColumnType.nameOf(declared) + " to an array");
        }
        return result;
    }

    private static BatchArrayTransform transform(ScalarLowering.Operation operation, FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final BoundExpression arg = call.argumentAt(0);
        final ArrayKernel array = owner.array(arg, input);
        final BatchArrayTransform result = new BatchArrayTransform(call, owner);
        result.dynamicType = array::type;
        switch (operation) {
            case ARRAY_CUM_SUM -> {
                final DoubleArrayCumSumFunctionFactory.Cumulative cumulative = new DoubleArrayCumSumFunctionFactory.Cumulative();
                result.dynamicType = null;
                result.compute = row -> cumulative.sum(array.array(row), result.out());
            }
            case ARRAY_ROUND -> {
                final BoundExpression scale = call.argumentAt(1);
                final FixedWidthKernel places = owner.argument(scale, ColumnType.INT, input);
                if (scale instanceof ConstantExpression && (int) places.get(0) >= 0) {
                    final int decimals = (int) places.get(0);
                    result.compute = row -> {
                        final ArrayView value = array.array(row);
                        if (value.isNull()) {
                            return value;
                        }
                        return decimals + 2 < Numbers.pow10max ? DoubleArrayRoundFunctionFactory.positive(value, result.out(), decimals)
                                : DoubleArrayRoundFunctionFactory.degenerate(value, result.out());
                    };
                } else {
                    result.compute = row -> {
                        final ArrayView value = array.array(row);
                        return value.isNull() ? value : DoubleArrayRoundFunctionFactory.variable(value, result.out(), (int) places.get(row));
                    };
                }
            }
            case ARRAY_REVERSE -> result.compute = row -> DoubleArrayReverseFunctionFactory.reverse(array.array(row), result.out());
            case ARRAY_NEG -> result.compute = row -> DoubleNegArrayFunctionFactory.negate(array.array(row), result.out());
            case ARRAY_FLATTEN -> {
                final DerivedArrayView view = result.newView();
                result.dynamicType = null;
                result.compute = row -> DoubleArrayFlattenFunctionFactory.flatten(array.array(row), result.out(), view);
            }
            case ARRAY_TRANSPOSE -> {
                final DerivedArrayView view = result.newView();
                result.compute = row -> {
                    view.of(array.array(row));
                    view.transpose();
                    return view;
                };
            }
            case ARRAY_MATMUL -> {
                final BoundExpression arg2 = call.argumentAt(1);
                final ArrayKernel second = owner.array(arg2, input);
                final int leftPos = arg.getPosition();
                final int rightPos = arg2.getPosition();
                DoubleMatrixMultiplyFunctionFactory.validateDimensionality(array.type(), leftPos, "left");
                DoubleMatrixMultiplyFunctionFactory.validateDimensionality(second.type(), rightPos, "right");
                owner.onOpen((symbols, context) -> {
                    DoubleMatrixMultiplyFunctionFactory.validateDimensionality(array.type(), leftPos, "left");
                    DoubleMatrixMultiplyFunctionFactory.validateDimensionality(second.type(), rightPos, "right");
                });
                final DerivedArrayView leftView = result.newView();
                final DerivedArrayView rightView = result.newView();
                result.dynamicType = null;
                result.compute = row -> DoubleMatrixMultiplyFunctionFactory.multiply(array.array(row), second.array(row), result.out(),
                        leftView, rightView, leftPos, rightPos, result.type);
            }
            case ARRAY_SHIFT -> {
                final FixedWidthKernel offset = owner.argument(call.argumentAt(1), ColumnType.INT, input);
                final FixedWidthKernel fill = call.getArgumentCount() == 3 ? owner.argument(call.argumentAt(2), ColumnType.DOUBLE, input)
                        : row -> Double.doubleToRawLongBits(Double.NaN);
                result.compute = row -> {
                    final ArrayView value = array.array(row);
                    if (value.isNull()) {
                        return value;
                    }
                    final int by = (int) offset.get(row);
                    return by == 0 ? value : DoubleArrayShiftFunctionFactory.shift(value, result.out(), by, Double.longBitsToDouble(fill.get(row)));
                };
            }
            case ARRAY_SORT -> {
                final FixedWidthKernel descending = call.getArgumentCount() == 1 ? row -> 0 : owner.argument(call.argumentAt(1), ColumnType.BOOLEAN, input);
                final FixedWidthKernel nullsFirst = call.getArgumentCount() == 3 ? owner.argument(call.argumentAt(2), ColumnType.BOOLEAN, input) : descending;
                final DoubleArraySortFunctionFactory.Sorter sorter = new DoubleArraySortFunctionFactory.Sorter();
                result.compute = row -> sorter.sort(array.array(row), result.out(), descending.get(0) != 0, nullsFirst.get(0) != 0);
            }
            default -> throw new AssertionError(operation);
        }
        if (result.dynamicType != null) {
            result.bindAssignedType(owner);
        }
        return result;
    }

    @Override
    public ArrayView array(int row) {
        return compute.apply(row);
    }

    void assignType(int assignedType) throws SqlException {
        if (dynamicType == null) {
            throw SqlException.inconvertibleTypes(position, type, assignedType);
        }
        this.assignedType = assignedType;
    }

    @Override
    public int type() {
        return assignedType != ColumnType.UNDEFINED ? assignedType : dynamicType == null ? type : dynamicType.getAsInt();
    }

    private void bindAssignedType(BatchExpressionCompiler owner) {
        if (!ColumnType.isUndefined(dynamicType.getAsInt())) {
            return;
        }
        if (!ColumnType.isUndefined(type)) {
            assignedType = type;
        }
        owner.onOpen((symbols, context) -> {
            if (assignedType != ColumnType.UNDEFINED) {
                final int actual = dynamicType.getAsInt();
                if (actual != assignedType) {
                    throw SqlException.inconvertibleTypes(position, actual, assignedType);
                }
            }
        });
    }

    @Override
    public void cursorClosed() {
        if (borrowed != null) {
            for (int i = 0; i < borrowed.size(); i++) {
                borrowed.getQuick(i).ofNull();
            }
        }
        if (elementInputs != null) {
            for (int i = 0; i < elementInputs.size(); i++) {
                elementInputs.setQuick(i, null);
            }
        }
        out = Misc.free(out);
        elementKernel = Misc.free(elementKernel);
        tracker = null;
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) {
        tracker = context.getMemoryTracker();
    }

    private DerivedArrayView newView() {
        if (borrowed == null) {
            borrowed = new ObjList<>(2);
        }
        final DerivedArrayView view = new DerivedArrayView();
        borrowed.add(view);
        return view;
    }

    private DirectArray out() {
        if (out == null) {
            out = new DirectArray(configuration, tracker);
        }
        return out;
    }
}
