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

package io.questdb.griffin.batch.expr;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.array.ArrayCreateFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayElemAvgFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayElemMaxFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayElemMinFunctionFactory;
import io.questdb.griffin.engine.functions.array.DoubleArrayElemSumFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.StringToStringArrayFunction;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * Lowers the array operations whose programs hold more than their arguments: the positions their errors show and the
 * limit of the elements an array may have, see {@code qdbr/src/kernel/expr/ops/array/mod.rs}. The other ones lower as
 * any call does.
 * <p>
 * It also reports what the batch kernels of these operations reject as they compile, with the same errors.
 */
final class NativeArrayLowering {
    /**
     * The functions of ARRAY_ELEMENTWISE, as the program names them.
     */
    private static final int ELEMENTWISE_AVG = 1;
    private static final int ELEMENTWISE_MAX = 3;
    private static final int ELEMENTWISE_MIN = 2;
    private static final int ELEMENTWISE_SUM = 0;

    private NativeArrayLowering() {
    }

    /**
     * Writes {@code call} and returns its instruction, or returns -1 when the call lowers as any other.
     */
    static int lower(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final ScalarLowering.Operation operation = call.getOverload().getScalarLowering();
        if (operation == null) {
            return -1;
        }
        if (!scope.isChecked() && scope.instantiator() != null && isCheckedAtOpen(call, operation, scope.bindings())) {
            scope.bindings().slot(NativeSlot.check(call));
            // the function of the call opens those of its arguments
            scope = scope.checked();
        }
        return switch (operation) {
            case ARRAY_ADD, ARRAY_DIV, ARRAY_MUL, ARRAY_SUB -> {
                final int n = arguments(call, scope);
                writer.immediate(call.argumentAt(0).getPosition());
                yield limited(call, n, scope);
            }
            case ARRAY_BUILD -> build(call, scope);
            case ARRAY_CUM_SUM, ARRAY_NEG, ARRAY_REVERSE, ARRAY_ROUND, ARRAY_SHIFT, ARRAY_SORT ->
                    limited(call, arguments(call, scope), scope);
            case ARRAY_DIM_LENGTH -> {
                final int n = arguments(call, scope);
                writer.immediate(call.argumentAt(1).getPosition());
                yield call(call, n, writer);
            }
            case ARRAY_DOT_PRODUCT, ARRAY_INSERTION_POINT, ARRAY_POSITION -> {
                final int n = arguments(call, scope);
                writer.immediate(call.argumentAt(call.getOverload().isSwapped() && n == 2 ? 1 : 0).getPosition());
                yield call(call, n, writer);
            }
            case ARRAY_ELEMENTWISE -> elementwise(call, scope);
            case ARRAY_LITERAL -> isLiteral(call) ? literal(call, scope) : stack(call, scope);
            case ARRAY_MATMUL -> {
                final int n = arguments(call, scope);
                writer.immediate(call.argumentAt(0).getPosition());
                writer.immediate(call.argumentAt(1).getPosition());
                yield limited(call, n, scope);
            }
            case ARRAY_SUBSCRIPT -> subscript(call, scope);
            case FOLDED -> writer.string(textArray(call, scope).text(), BoundExpression.CONSTANT);
            case CAST -> {
                if (!ColumnType.isArray(call.getDataType()) || !ColumnType.isArray(call.argumentAt(0).getDataType())) {
                    yield -1;
                }
                final BoundExpression argument = call.argumentAt(0);
                scope.argument(argument, ColumnType.ARRAY);
                if (argument.getDataType() != call.getDataType()) {
                    writer.immediate(argument.getPosition());
                }
                yield call(call, 1, writer);
            }
            case L2PRICE_ARRAY -> {
                final int n = arguments(call, scope);
                writer.immediate(call.argumentAt(1).getPosition());
                writer.immediate(call.argumentAt(2).getPosition());
                yield call(call, n, writer);
            }
            case STRING_ARRAY_SUBSCRIPT -> textSubscript(call, scope);
            default -> -1;
        };
    }

    /**
     * Writes the arguments of {@code call} in the order of its operation and returns their number.
     */
    private static int arguments(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final int n = call.getArgumentCount();
        final boolean isSwapped = overload.isSwapped() && n == 2;
        for (int i = 0; i < n; i++) {
            final int at = isSwapped ? 1 - i : i;
            final int declared = overload.getArgTypeWithFlags(at);
            scope.argument(call.argumentAt(at), FunctionFactoryDescriptor.isArray(declared) ? ColumnType.ARRAY
                    : FunctionFactoryDescriptor.toTypeTag(declared));
        }
        return n;
    }

    /**
     * The bound of a range as Java shows it: an INT NULL as a LONG NULL.
     */
    private static long bound(long value) {
        return value == Numbers.INT_NULL ? Numbers.LONG_NULL : value;
    }

    private static int build(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        // the first argument, the number of the fillers, only picks the type of the result
        limit(call, scope);
        final int n = call.getArgumentCount();
        for (int i = 1; i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            scope.argument(argument, ColumnType.isArray(argument.getDataType()) ? ColumnType.ARRAY : i == 1 ? ColumnType.LONG : ColumnType.DOUBLE);
        }
        writer.immediate(call.argumentAt(1).getPosition());
        writer.immediate(call.getPosition());
        return call(call, n, writer);
    }

    private static int call(FunctionExpression call, int argCount, NativeProgramWriter writer) {
        return call(call, call.getOverload().getScalarLowering().name(), argCount, writer);
    }

    private static int call(FunctionExpression call, String name, int argCount, NativeProgramWriter writer) {
        return writer.call(name, NativeExpressionLowering.flags(call), call.getDataType(), argCount);
    }

    private static void checkRange(BoundExpression range, int dim) throws SqlException {
        final long lo;
        final long hi;
        if (range instanceof ConstantExpression constant) {
            lo = constant.getLongValue();
            hi = constant.getIntervalHi();
        } else if (range instanceof FunctionExpression fn && fn.argumentAt(0) instanceof ConstantExpression lower
                && (fn.getArgumentCount() == 1 || fn.argumentAt(1) instanceof ConstantExpression)) {
            lo = lower.getInt();
            hi = fn.getArgumentCount() == 1 ? Long.MAX_VALUE : ((ConstantExpression) fn.argumentAt(1)).getInt();
        } else {
            return;
        }
        if (lo == 0 || hi == 0) {
            throw SqlException.position(range.getPosition()).put("array slice bounds must be non-zero [dim=").put(dim)
                    .put(", lowerBound=").put(bound(lo)).put(", upperBound=").put(bound(hi)).put(']');
        }
    }

    /**
     * Writes the elements of the nested literals of numbers in row-major order, and adds the length of each dimension to {@code shape}.
     */
    private static int collect(FunctionExpression call, IntList shape, int depth, NativeLoweringScope scope) throws SqlException {
        final int n = call.getArgumentCount();
        if (shape.size() == depth) {
            shape.add(n);
        }
        int count = 0;
        int nestedCount = -1;
        for (int i = 0; i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (argument instanceof FunctionExpression child && ColumnType.isArray(argument.getDataType())) {
                final int elements = collect(child, shape, depth + 1, scope);
                // the binding checks the literals and isLiteral() the constants among them
                assert i == 0 || nestedCount == elements;
                nestedCount = elements;
                count += elements;
            } else {
                final int type = argument.getDataType();
                ArrayCreateFunctionFactory.validateElemType(type, argument.getPosition());
                scope.argument(argument, type == ColumnType.BOOLEAN ? ColumnType.BOOLEAN : ColumnType.DOUBLE);
                count++;
            }
        }
        return count;
    }

    /**
     * The most elements of an array {@code call} computes.
     */
    private static int elementLimit(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        return scope.requireConfiguration(call).maxArrayElementCount();
    }

    private static int elementwise(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final int n = call.getArgumentCount();
        for (int i = 0; i < n; i++) {
            scope.argument(call.argumentAt(i), ColumnType.ARRAY);
        }
        final FunctionFactory factory = call.getOverload().getImplementation();
        writer.immediate(switch (factory) {
            case DoubleArrayElemAvgFunctionFactory ignored -> ELEMENTWISE_AVG;
            case DoubleArrayElemMaxFunctionFactory ignored -> ELEMENTWISE_MAX;
            case DoubleArrayElemMinFunctionFactory ignored -> ELEMENTWISE_MIN;
            case DoubleArrayElemSumFunctionFactory ignored -> ELEMENTWISE_SUM;
            default -> throw new AssertionError(factory);
        });
        writer.immediate(call.getPosition());
        return limited(call, n, scope);
    }

    /**
     * Adds the limit as an argument of the next call.
     */
    private static void limit(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        scope.argument(ColumnType.LONG, elementLimit(call, scope));
    }

    /**
     * Writes {@code call} with the limit as its last immediate.
     */
    private static int limited(FunctionExpression call, int argCount, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        writer.immediate(elementLimit(call, scope));
        return call(call, argCount, writer);
    }

    /**
     * Whether the functions of {@code call} check the dimensions of its arrays as the execution opens: those of a bind
     * variable, or a constant dimension the array does not have. A call over a sub-query is left to the checks of the
     * rows, which would otherwise read the sub-query once more.
     */
    private static boolean isCheckedAtOpen(FunctionExpression call, ScalarLowering.Operation operation, NativeBindings bindings) {
        if (call.getArgumentCount() == 0) {
            return false;
        }
        final int dims = ColumnType.decodeKnownArrayDimensionality(call.argumentAt(0).getDataType());
        boolean isChecked = operation == ScalarLowering.Operation.ARRAY_DIM_LENGTH && dims > 0
                && call.argumentAt(1) instanceof ConstantExpression dimension && dimension.getInt() > dims;
        for (int i = 0, n = call.getArgumentCount(); i < n && !isChecked; i++) {
            isChecked = ColumnType.isArrayWithWeakDims(call.argumentAt(i).getDataType());
        }
        return isChecked && !LogicalPlans.hasSubquery(call) && !hasLocal(call, bindings);
    }

    private static boolean hasLocal(BoundExpression expression, NativeBindings bindings) {
        if (expression instanceof ColumnExpression col) {
            return bindings.getLocal(col) >= 0;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null && hasLocal(argument, bindings)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static int literal(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final IntList shape = new IntList();
        final int count = collect(call, shape, 0, scope);
        final int limit = elementLimit(call, scope);
        if (count > limit) {
            throw CairoException.nonCritical().position(call.getPosition()).put("array element count exceeds max [max=")
                    .put(limit).put(", shape=").put(shape).put(']');
        }
        // ARRAY[] is empty in every dimension of the type a cast gives it
        for (int i = 0, n = ColumnType.decodeArrayDimensionality(call.getDataType()); i < n; i++) {
            writer.immediate(i < shape.size() ? shape.getQuick(i) : 0);
        }
        return call(call, count, writer);
    }

    /**
     * An array of arrays that are no literals of numbers.
     */
    private static int stack(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        limit(call, scope);
        final int n = call.getArgumentCount();
        for (int i = 0; i < n; i++) {
            final BoundExpression argument = call.argumentAt(i);
            validateSubArray(argument, call.getDataType());
            scope.argument(argument, ColumnType.ARRAY);
        }
        for (int i = 0; i < n; i++) {
            writer.immediate(call.argumentAt(i).getPosition());
        }
        return call(call, "ARRAY_STACK", n + 1, writer);
    }

    private static int subscript(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        final ObjList<BoundExpression> args = new ObjList<>(call.getArgumentCount());
        collectSubscripts(call, args);
        final BoundExpression array = args.getQuick(0);
        if (ColumnType.isArrayWithWeakDims(array.getDataType())) {
            throw SqlException.$(array.getPosition(), "array bind variable access is not supported");
        }
        scope.argument(array, ColumnType.ARRAY);
        final int n = args.size();
        for (int i = 1; i < n; i++) {
            final BoundExpression index = args.getQuick(i);
            final int type = index.getDataType();
            if (type == ColumnType.INTERVAL_RAW) {
                checkRange(index, i);
                if (index instanceof ConstantExpression constant) {
                    writer.argument(writer.constant(type, 0, 0, constant.getLongValue(), constant.getIntervalHi(), BoundExpression.CONSTANT), type);
                } else {
                    scope.argument(index, type);
                }
                continue;
            }
            scope.argument(index, ColumnType.LONG);
        }
        for (int i = 1; i < n; i++) {
            writer.immediate(args.getQuick(i).getPosition());
        }
        return call(call, n, writer);
    }

    /**
     * The array of texts that {@code expression} is: a constant, or a call whose factory returns one whatever the rows
     * are. The arguments a factory ignores, which can be sub-queries, stay unbuilt.
     */
    private static StringArrayConstant textArray(BoundExpression expression, NativeLoweringScope scope) throws SqlException {
        if (expression instanceof ConstantExpression constant) {
            return constant.getStringArrayValue();
        }
        final FunctionInstantiator instantiator = scope.instantiator();
        if (!(expression instanceof FunctionExpression call) || call.getDataType() != ColumnType.ARRAY_STRING || instantiator == null) {
            throw NativeExpressionLowering.unsupported(expression);
        }
        final SqlExecutionContext context = scope.requireContext(call);
        return (StringArrayConstant) (call.getOverload().getFactory().isArgumentIgnoring()
                ? instantiator.instantiateCall(call, _ -> NullConstant.NULL, context)
                : instantiator.instantiate(call, scope.input(), context));
    }

    private static int textSubscript(FunctionExpression call, NativeLoweringScope scope) throws SqlException {
        final NativeProgramWriter writer = scope.writer();
        scope.argument(call.argumentAt(1), ColumnType.INT);
        final StringArrayConstant texts = textArray(call.argumentAt(0), scope);
        final int n = texts.size();
        for (int i = 0; i < n; i++) {
            writer.argument(writer.string(texts.item(i), BoundExpression.CONSTANT), ColumnType.STRING);
        }
        // the array of current_schemas(), the only one that is not of a text, has its only item at every index
        writer.immediate(texts instanceof StringToStringArrayFunction ? 0 : 1);
        return call(call, n + 1, writer);
    }

    /**
     * Whether the array is one of numbers, or of literals nested in it. Literals of different shapes with a constant
     * among them fail the rows that read the array, as any two arrays of different shapes do.
     */
    private static boolean isLiteral(FunctionExpression call) {
        boolean isConstantNested = false;
        boolean isSameShape = true;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = call.argumentAt(i);
            if (!ColumnType.isArray(arg.getDataType())) {
                continue;
            }
            if (!(arg instanceof FunctionExpression child)
                    || child.getOverload().getScalarLowering() != ScalarLowering.Operation.ARRAY_LITERAL || !isLiteral(child)) {
                return false;
            }
            isConstantNested |= hasConstant(child);
            isSameShape &= hasSameShape(call.argumentAt(0), child);
        }
        return isSameShape || !isConstantNested;
    }

    /**
     * Whether the literal is a constant or has one nested in it.
     */
    private static boolean hasConstant(FunctionExpression literal) {
        if (literal.isConstant()) {
            return true;
        }
        for (int i = 0, n = literal.getArgumentCount(); i < n; i++) {
            if (literal.argumentAt(i) instanceof FunctionExpression child && ColumnType.isArray(child.getDataType()) && hasConstant(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether two literals, in each of which every sub-array has one shape, have the same shape.
     */
    private static boolean hasSameShape(BoundExpression literal, BoundExpression other) {
        while (literal instanceof FunctionExpression left && ColumnType.isArray(left.getDataType())
                && other instanceof FunctionExpression right && ColumnType.isArray(right.getDataType())) {
            if (left.getArgumentCount() != right.getArgumentCount()) {
                return false;
            }
            if (left.getArgumentCount() == 0) {
                return true;
            }
            literal = left.argumentAt(0);
            other = right.argumentAt(0);
        }
        return true;
    }

    /**
     * Checks that {@code argument} is an array of one dimension fewer than {@code type}, that of the literal.
     */
    static void validateSubArray(BoundExpression argument, int type) throws SqlException {
        final int argType = argument.getDataType();
        final int position = argument.getPosition();
        if (!ColumnType.isArray(argType)) {
            throw SqlException.$(position, "mixed array and non-array elements");
        }
        SqlUtil.checkArrayDimensionsKnown(argType, position);
        if (ColumnType.decodeArrayDimensionality(argType) != ColumnType.decodeArrayDimensionality(type) - 1) {
            throw SqlException.$(position, "sub-arrays don't match in number of dimensions");
        }
    }

    static void collectSubscripts(FunctionExpression call, ObjList<BoundExpression> args) {
        final BoundExpression first = call.argumentAt(0);
        if (first instanceof FunctionExpression nested && nested.getOverload().getScalarLowering() == ScalarLowering.Operation.ARRAY_SUBSCRIPT
                && onlyIndices(nested)) {
            collectSubscripts(nested, args);
        } else {
            args.add(first);
        }
        for (int i = 1; i < call.getArgumentCount(); i++) {
            args.add(call.argumentAt(i));
        }
    }

    private static boolean onlyIndices(FunctionExpression call) {
        for (int i = 1; i < call.getArgumentCount(); i++) {
            if (ColumnType.isInterval(call.argumentAt(i).getDataType())) {
                return false;
            }
        }
        return true;
    }
}
