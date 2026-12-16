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

package io.questdb.griffin.engine.functions.array;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.arr.FunctionArray;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantValue;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.commonWideningType;
import static io.questdb.cairo.ColumnType.decodeArrayElementType;

public class ArrayCreateFunctionFactory implements FunctionFactory {
    private static final FiberLocal<BoundShapes> tlBoundShapes = new FiberLocal<>(BoundShapes::new);

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        validateBoundArgsAndResolveType(args, argPositions, bindContext);
        checkBoundShapes(args, argPositions, bindContext);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        final int n = argTypes.size();
        if (n == 0) {
            return ColumnType.encodeArrayType(ColumnType.UNDEFINED, 1);
        }
        final int type0 = argTypes.getQuick(0);
        if (!ColumnType.isArray(type0)) {
            return ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        }
        final int nestedDims = ColumnType.decodeWeakArrayDimensionality(type0);
        if (nestedDims == -1) {
            return ColumnType.UNDEFINED;
        }
        int commonElemType = decodeArrayElementType(type0);
        for (int i = 1; i < n; i++) {
            final int typeI = argTypes.getQuick(i);
            if (!ColumnType.isArray(typeI)) {
                return ColumnType.UNDEFINED;
            }
            // an empty sub-array of no element type, ARRAY[], takes the type of the others
            final int elemTypeI = decodeArrayElementType(typeI);
            if (commonElemType == ColumnType.UNDEFINED) {
                commonElemType = elemTypeI;
            } else if (elemTypeI != ColumnType.UNDEFINED) {
                commonElemType = commonWideningType(commonElemType, elemTypeI);
            }
        }
        return ColumnType.encodeArrayType(ColumnType.tagOf(commonElemType), nestedDims + 1);
    }

    @Override
    public String getSignature() {
        return "array(V)";
    }

    /**
     * An array of sub-arrays fails when their shapes differ, unless binding checks them all constant or code generation
     * all arrays of elements.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        if (args.size() < 2 || !ColumnType.isArray(args.getQuick(0).getDataType())) {
            return false;
        }
        boolean isConstant = true;
        boolean isElementArrays = true;
        for (int i = 0, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            isConstant &= arg.isConstant();
            isElementArrays &= functionArrayFlatLen(arg) >= 0;
        }
        return !isConstant && !isElementArrays;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        int outerDimLen = args == null ? 0 : args.size();
        if (outerDimLen == 0) {
            return ArrayConstant.emptyUntyped(1);
        }
        Function arg0 = args.getQuick(0);
        int arg0Pos = argPositions.getQuick(0);
        int type0 = arg0.getType();
        if (!ColumnType.isArray(type0)) {
            validateElemType(type0, arg0Pos);
            for (int i = 1; i < outerDimLen; i++) {
                Function argI = args.getQuick(i);
                int typeI = argI.getType();
                if (ColumnType.isArray(typeI)) {
                    throw SqlException.$(argPositions.getQuick(i), "mixed array and non-array elements");
                }
                validateElemType(typeI, argPositions.getQuick(i));
            }
            final short commonElemType = ColumnType.decodeArrayElementType(getResultType(ResultTypes.argTypes(args)));
            if (!ColumnType.isSupportedArrayElementType(commonElemType)) {
                throw SqlException.position(arg0Pos)
                        .put("unsupported array element type [type=")
                        .put(ColumnType.nameOf(commonElemType))
                        .put(']');
            }
            final FunctionArray array = new FunctionArray(commonElemType, 1);
            array.setDimLen(0, outerDimLen);
            array.applyShape(configuration, arg0Pos);
            for (int i = 0; i < outerDimLen; i++) {
                Function argI = args.getQuick(i);
                array.putFunction(i, argI);
            }
            return new FunctionArrayFunction(array);
        }

        // First argument is an array, validate that all of them arrays. Mixed array and
        // non-array arguments aren't allowed, because they must all come together to form
        // a new array with one more dimension.
        SqlUtil.checkArrayDimensionsKnown(type0, arg0Pos);
        final int nestedDims = ColumnType.decodeArrayDimensionality(type0);
        for (int i = 1, n = args.size(); i < n; i++) {
            Function argI = args.getQuick(i);
            int typeI = argI.getType();
            int argPosI = argPositions.getQuick(i);
            if (!ColumnType.isArray(typeI)) {
                throw SqlException.$(argPosI, "mixed array and non-array elements");
            }
            SqlUtil.checkArrayDimensionsKnown(typeI, argPosI);
            if (ColumnType.decodeArrayDimensionality(typeI) != nestedDims) {
                throw SqlException.$(argPosI, "sub-arrays don't match in number of dimensions");
            }
        }
        final short commonElemType = ColumnType.decodeArrayElementType(getResultType(ResultTypes.argTypes(args)));

        FUNCTION_ARRAY:
        if (arg0 instanceof FunctionArrayFunction) {
            for (int i = 1; i < outerDimLen; i++) {
                if (!(args.getQuick(i) instanceof FunctionArrayFunction)) {
                    break FUNCTION_ARRAY;
                }
            }
            // All arguments are of type FunctionArrayFunction, we can gather all their
            // functions into a new single FunctionArrayFunction
            FunctionArray array0 = (FunctionArray) arg0.getArray(null);
            final int nestedElemCount = array0.getFlatViewLength();
            for (int n = args.size(), i = 1; i < n; i++) {
                if (args.getQuick(i).getArray(null).getFlatViewLength() != nestedElemCount) {
                    throw SqlException.$(argPositions.getQuick(i), "element counts in sub-arrays don't match");
                }
            }
            final FunctionArray array = new FunctionArray(commonElemType, nestedDims + 1);
            array.setDimLen(0, outerDimLen);
            for (int i = 0; i < nestedDims; i++) {
                array.setDimLen(i + 1, array0.getDimLen(i));
            }
            array.applyShape(configuration, arg0Pos);
            int flatIndex = 0;
            for (int i = 0; i < outerDimLen; i++) {
                FunctionArray arrayI = (FunctionArray) args.getQuick(i).getArray(null);
                for (int j = 0; j < nestedElemCount; j++) {
                    array.putFunction(flatIndex++, arrayI.getFunctionAtFlatIndex(j));
                }
            }
            return new FunctionArrayFunction(array);
        }

        // Arguments aren't all FunctionArrayFunctions, treat them generically as some kind of array functions.
        return new ArrayFunctionArrayFunction(
                configuration,
                new ObjList<>(args),
                new IntList(argPositions),
                commonElemType,
                nestedDims
        );
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) {
        return ColumnType.ARRAY;
    }

    @Override
    public int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) {
        return ColumnType.ARRAY;
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return validateBoundArgsAndResolveType(args, argPositions, bindContext);
    }

    /**
     * Reports what building the array of constant sub-arrays reports when their shapes differ, see
     * {@link ArrayFunctionArrayFunction#getArray}: the function folds to a constant, which reads the array, so it fails
     * at the first sub-array whose shape is not the first one's, unless a NULL sub-array comes first and makes the
     * array NULL. It reads the shapes the binder knows, see {@link BoundShapes#read}, and stops at a sub-array whose
     * shape it does not know or that is NULL, as the first one that differs may be that one.
     */
    private static void checkBoundShapes(
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        final int n = args == null ? 0 : args.size();
        if (n < 2 || !ColumnType.isArray(args.getQuick(0).getDataType())) {
            return;
        }
        for (int i = 0; i < n; i++) {
            if (!args.getQuick(i).isConstant()) {
                return;
            }
        }
        final BoundShapes shapes = tlBoundShapes.get();
        final IntList shape0 = shapes.at(0);
        if (!shapes.read(args.getQuick(0), shape0, 2, bindContext)) {
            return;
        }
        final IntList shapeI = shapes.at(1);
        for (int i = 1; i < n; i++) {
            if (!shapes.read(args.getQuick(i), shapeI, 2, bindContext)) {
                return;
            }
            if (!shapeI.equals(shape0)) {
                throw SqlException.$(argPositions.getQuick(i), "array shapes don't match");
            }
        }
    }

    private static int functionArrayFlatLen(BoundExpression expr) {
        if (expr instanceof FunctionExpression call && !call.isConstant() && isCreateCall(call)) {
            final int n = call.getArgumentCount();
            if (n == 0) {
                return -1;
            }
            if (!ColumnType.isArray(call.argumentAt(0).getDataType())) {
                return n;
            }
            final int childLen = functionArrayFlatLen(call.argumentAt(0));
            if (childLen < 0) {
                return -1;
            }
            for (int i = 1; i < n; i++) {
                if (functionArrayFlatLen(call.argumentAt(i)) < 0) {
                    return -1;
                }
            }
            return n * childLen;
        }
        return -1;
    }

    private static boolean isCreateCall(FunctionExpression call) {
        return call.getOverload().getFactory() instanceof ArrayCreateFunctionFactory;
    }

    private int validateBoundArgsAndResolveType(
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        final int outerDimLen = args == null ? 0 : args.size();
        if (outerDimLen == 0) {
            return ColumnType.encodeArrayType(ColumnType.UNDEFINED, 1);
        }
        final int arg0Pos = argPositions.getQuick(0);
        final int type0 = args.getQuick(0).getDataType();
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0; i < outerDimLen; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        if (!ColumnType.isArray(type0)) {
            validateElemType(type0, arg0Pos);
            for (int i = 1; i < outerDimLen; i++) {
                final int typeI = args.getQuick(i).getDataType();
                if (ColumnType.isArray(typeI)) {
                    throw SqlException.$(argPositions.getQuick(i), "mixed array and non-array elements");
                }
                validateElemType(typeI, argPositions.getQuick(i));
            }
            final int resultType = getResultType(argTypes);
            final short commonElemType = ColumnType.decodeArrayElementType(resultType);
            if (!ColumnType.isSupportedArrayElementType(commonElemType)) {
                throw SqlException.position(arg0Pos)
                        .put("unsupported array element type [type=")
                        .put(ColumnType.nameOf(commonElemType))
                        .put(']');
            }
            return resultType;
        }

        SqlUtil.checkArrayDimensionsKnown(type0, arg0Pos);
        final int nestedDims = ColumnType.decodeArrayDimensionality(type0);
        for (int i = 1; i < outerDimLen; i++) {
            final int typeI = args.getQuick(i).getDataType();
            final int argPosI = argPositions.getQuick(i);
            if (!ColumnType.isArray(typeI)) {
                throw SqlException.$(argPosI, "mixed array and non-array elements");
            }
            SqlUtil.checkArrayDimensionsKnown(typeI, argPosI);
            if (ColumnType.decodeArrayDimensionality(typeI) != nestedDims) {
                throw SqlException.$(argPosI, "sub-arrays don't match in number of dimensions");
            }
        }

        final int flatLen0 = functionArrayFlatLen(args.getQuick(0));
        if (flatLen0 >= 0) {
            boolean allFunctionArrays = true;
            for (int i = 1; i < outerDimLen; i++) {
                if (functionArrayFlatLen(args.getQuick(i)) < 0) {
                    allFunctionArrays = false;
                    break;
                }
            }
            if (allFunctionArrays) {
                for (int i = 1; i < outerDimLen; i++) {
                    if (functionArrayFlatLen(args.getQuick(i)) != flatLen0) {
                        throw SqlException.$(argPositions.getQuick(i), "element counts in sub-arrays don't match");
                    }
                }
            }
        }
        return getResultType(argTypes);
    }

    /**
     * Element functions are read via {@code getDouble()} without a cast wrapper, so a type that
     * doesn't implicitly convert to DOUBLE would throw {@code UnsupportedOperationException} at run time.
     * BOOLEAN is the exception: it carries no DOUBLE overload, yet {@code BooleanFunction.getDouble()}
     * is implemented and yields 1 or 0.
     */
    private static void validateElemType(int elemType, int elemPos) throws SqlException {
        short tag = ColumnType.tagOf(elemType);
        if (tag != ColumnType.UNDEFINED
                && tag != ColumnType.BOOLEAN
                && ColumnType.overloadDistance(tag, ColumnType.DOUBLE) == ColumnType.OVERLOAD_NONE
        ) {
            throw SqlException.position(elemPos)
                    .put("unsupported array element type [type=")
                    .put(ColumnType.nameOf(elemType))
                    .put(']');
        }
    }

    /**
     * The shapes of constant arrays that {@link #checkBoundShapes} reads, a list of the length of each dimension.
     */
    private static class BoundShapes {
        // the shapes read at each depth of the sub-arrays
        private final ObjList<IntList> shapes = new ObjList<>();
        private final ConstantValue value = new ConstantValue();

        IntList at(int depth) {
            while (shapes.size() <= depth) {
                shapes.add(new IntList());
            }
            final IntList shape = shapes.getQuick(depth);
            shape.clear();
            return shape;
        }

        /**
         * Appends the shape of a constant array to {@code sink}: of an ARRAY[] literal, its length and the shape of its
         * sub-arrays, which the binder checks as it binds the literal, see {@link #checkBoundShapes}, and of any other
         * constant array, the shape of the value the binder reads, see {@link BindCallContext#readConstantValue}.
         * Returns false when it does not know the shape of the array or of one of its sub-arrays: the binder reads no
         * value or a NULL.
         */
        boolean read(BoundExpression array, IntList sink, int depth, BindCallContext bindContext) throws SqlException {
            sink.clear();
            return append(array, sink, depth, bindContext);
        }

        private boolean append(BoundExpression array, IntList sink, int depth, BindCallContext bindContext) throws SqlException {
            if (array instanceof FunctionExpression call && isCreateCall(call)) {
                final int n = call.getArgumentCount();
                sink.add(n);
                if (n == 0 || !ColumnType.isArray(call.argumentAt(0).getDataType())) {
                    return true;
                }
                final IntList subShape = at(depth);
                for (int i = 1; i < n; i++) {
                    subShape.clear();
                    if (!append(call.argumentAt(i), subShape, depth + 1, bindContext)) {
                        return false;
                    }
                }
                return append(call.argumentAt(0), sink, depth + 1, bindContext);
            }
            if (!bindContext.readConstantValue(array, value) || value.isNull()) {
                return false;
            }
            for (int d = 0, m = value.getDimCount(); d < m; d++) {
                sink.add(value.getDimLen(d));
            }
            return true;
        }
    }

    private static class ArrayFunctionArrayFunction extends ArrayFunction implements MultiArgFunction {
        private final @NotNull IntList argPositions;
        private final @NotNull ObjList<Function> args;
        private final DirectArray arrayOut;

        public ArrayFunctionArrayFunction(
                @NotNull CairoConfiguration configuration,
                @NotNull ObjList<Function> args,
                @NotNull IntList argPositions,
                int commonElemType,
                int nestedNDims
        ) {
            try {
                this.type = ColumnType.encodeArrayType(ColumnType.tagOf(commonElemType), nestedNDims + 1);
                this.args = args;
                this.argPositions = argPositions;
                this.arrayOut = new DirectArray(configuration);
                arrayOut.setType(type);
            } catch (Throwable th) {
                close();
                throw th;
            }
        }

        @Override
        public @NotNull ObjList<Function> args() {
            return args;
        }

        @Override
        public void assignType(int type, BindVariableService bindVariableService) {
            this.type = type;
            arrayOut.setType(type);
        }

        @Override
        public void close() {
            Misc.free(arrayOut);
            MultiArgFunction.super.close();
        }

        /**
         * Builds the array of the sub-arrays, or a NULL array at the first NULL sub-array: a NULL array has no shape,
         * and an array operator over a NULL array returns NULL.
         */
        @Override
        public ArrayView getArray(Record rec) {
            final ArrayView array0 = args.getQuick(0).getArray(rec);
            if (array0.isNull()) {
                arrayOut.ofNull();
                return arrayOut;
            }
            if (arrayOut.getType() != type) {
                // a NULL row wiped the type and the shape
                arrayOut.setType(type);
            }
            final short type0 = array0.getElemType();
            final short outType = arrayOut.getElemType();
            if (type0 != ColumnType.UNDEFINED && type0 != outType) {
                throw CairoException.nonCritical().position(argPositions.getQuick(0))
                        .put("sub-array has different type [subArrayType=").put(type0)
                        .put(", thisArrayType=").put(outType);
            }
            final int dims = array0.getDimCount();
            arrayOut.clear();
            arrayOut.setDimLen(0, args.size());
            for (int dim = 0; dim < dims; dim++) {
                arrayOut.setDimLen(dim + 1, array0.getDimLen(dim));
            }
            arrayOut.applyShape(argPositions.getQuick(0));
            final MemoryA memA = arrayOut.startMemoryA();
            array0.appendDataToMem(memA);
            for (int n = args.size(), i = 1; i < n; i++) {
                final ArrayView arrayI = args.getQuick(i).getArray(rec);
                if (arrayI.isNull()) {
                    arrayOut.ofNull();
                    return arrayOut;
                }
                final int argPosI = argPositions.getQuick(i);
                for (int dim = 0; dim < dims; dim++) {
                    if (arrayI.getDimLen(dim) != arrayOut.getDimLen(dim + 1)) {
                        throw CairoException.nonCritical().position(argPosI)
                                .put("array shapes don't match");
                    }
                }
                arrayI.appendDataToMem(memA);
            }
            return arrayOut;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("ARRAY[");
            String comma = "";
            for (int n = args.size(), i = 0; i < n; i++) {
                sink.val(comma);
                sink.val(args.getQuick(i));
                comma = ",";
            }
            sink.val(']');
        }
    }

    private static class FunctionArrayFunction extends ArrayFunction implements MultiArgFunction {
        private final FunctionArray array;

        public FunctionArrayFunction(FunctionArray array) {
            this.array = array;
            this.type = array.getType();
        }

        @Override
        public ObjList<Function> args() {
            return array.getFunctions();
        }

        @Override
        public void assignType(int type, BindVariableService bindVariableService) {
            assert array.isEmpty() : "array is not empty";
            this.type = type;
            array.setType(type);
        }

        @Override
        public void close() {
            MultiArgFunction.super.close();
            Misc.free(array);
        }

        @Override
        public ArrayView getArray(Record rec) {
            array.setRecord(rec);
            return array;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("ARRAY");
            array.toPlan(sink);
        }
    }
}
