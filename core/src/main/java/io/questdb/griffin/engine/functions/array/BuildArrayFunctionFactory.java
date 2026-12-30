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
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FallibleFunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.LongSupplier;

public class BuildArrayFunctionFactory implements FallibleFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        validateAndResolveType(position, args, argPositions);
        return null;
    }

    @Override
    public String getSignature() {
        return "array_build(lV)";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function count = args == null || args.size() == 0 ? null : args.getQuick(0);
        final Shape shape = resolve(position, args == null ? new IntList(0) : ResultTypes.argTypes(args), argPositions,
                count != null && count.isConstant() ? () -> count.getLong(null) : null);
        return new BuildArrayFunc(configuration, new ObjList<>(args), argPositions.getQuick(1), shape, position);
    }

    public static Shape resolve(int position, IntList types, IntList argPositions, LongSupplier count) throws SqlException {
        int argCount = types.size();
        if (argCount < 3) {
            throw SqlException.$(position, "array_build requires at least 3 arguments: nArrays, size, filler(s)");
        }

        int nArraysPos = argPositions.getQuick(0);
        if (!ColumnType.isSameOrBuiltInWideningCast(types.getQuick(0), ColumnType.LONG)) {
            throw SqlException.$(nArraysPos, "nArrays must be an integer");
        }
        if (count == null) {
            throw SqlException.$(nArraysPos, "nArrays must be a constant");
        }
        long nArraysLong = count.getAsLong();
        if (nArraysLong < 1 || nArraysLong > ArrayView.DIM_MAX_LEN) {
            throw SqlException.$(nArraysPos, "nArrays out of range [nArrays=").put(nArraysLong)
                    .put(", max=").put(ArrayView.DIM_MAX_LEN).put(']');
        }
        int nArrays = (int) nArraysLong;

        int expectedArgCount = 2 + nArrays;
        if (argCount != expectedArgCount) {
            throw SqlException.$(position, "array_build with nArrays=").put(nArrays)
                    .put(" requires ").put(expectedArgCount)
                    .put(" arguments, got ").put(argCount);
        }

        int sizePos = argPositions.getQuick(1);
        int sizeType = types.getQuick(1);
        boolean sizeIsArray = ColumnType.isArray(sizeType);
        if (sizeIsArray) {
            int sizeDims = ColumnType.decodeWeakArrayDimensionality(sizeType);
            if (sizeDims != 1 || ColumnType.decodeArrayElementType(sizeType) != ColumnType.DOUBLE) {
                throw SqlException.$(sizePos, "size array argument must be DOUBLE[]");
            }
        } else if (!ColumnType.isSameOrBuiltInWideningCast(sizeType, ColumnType.LONG)) {
            throw SqlException.$(sizePos, "size must be an integer or a DOUBLE[] array");
        }

        boolean[] fillerIsArray = new boolean[nArrays];
        for (int i = 0; i < nArrays; i++) {
            int argIndex = 2 + i;
            int fillerPos = argPositions.getQuick(argIndex);
            int fillerType = types.getQuick(argIndex);
            if (ColumnType.isArray(fillerType)) {
                int fillerDims = ColumnType.decodeWeakArrayDimensionality(fillerType);
                if (fillerDims != 1 || ColumnType.decodeArrayElementType(fillerType) != ColumnType.DOUBLE) {
                    throw SqlException.$(fillerPos, "filler array argument must be DOUBLE[]");
                }
                fillerIsArray[i] = true;
            } else if (!ColumnType.isSameOrBuiltInWideningCast(fillerType, ColumnType.DOUBLE)) {
                throw SqlException.$(fillerPos, "filler must be a numeric value or a DOUBLE[] array");
            }
        }

        int returnType = ColumnType.encodeArrayType(ColumnType.DOUBLE, nArrays == 1 ? 1 : 2);
        return new Shape(nArrays, sizeIsArray, fillerIsArray, returnType);
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return validateAndResolveType(position, args, argPositions);
    }

    private static int validateAndResolveType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions
    ) throws SqlException {
        final int argCount = args == null ? 0 : args.size();
        if (argCount < 3) {
            throw SqlException.$(position, "array_build requires at least 3 arguments: nArrays, size, filler(s)");
        }

        final BoundExpression nArraysArg = args.getQuick(0);
        final int nArraysPos = argPositions.getQuick(0);
        final int nArraysType = nArraysArg.getDataType();
        if (!ColumnType.isSameOrBuiltInWideningCast(nArraysType, ColumnType.LONG)) {
            throw SqlException.$(nArraysPos, "nArrays must be an integer");
        }
        if (!(nArraysArg instanceof ConstantExpression nArraysConst)) {
            throw SqlException.$(nArraysPos, "nArrays must be a constant");
        }
        final long nArraysLong = nArraysConst.getLong();
        if (nArraysLong < 1 || nArraysLong > ArrayView.DIM_MAX_LEN) {
            throw SqlException.$(nArraysPos, "nArrays out of range [nArrays=").put(nArraysLong)
                    .put(", max=").put(ArrayView.DIM_MAX_LEN).put(']');
        }
        final int nArrays = (int) nArraysLong;

        final int expectedArgCount = 2 + nArrays;
        if (argCount != expectedArgCount) {
            throw SqlException.$(position, "array_build with nArrays=").put(nArrays)
                    .put(" requires ").put(expectedArgCount)
                    .put(" arguments, got ").put(argCount);
        }

        final int sizePos = argPositions.getQuick(1);
        final int sizeType = args.getQuick(1).getDataType();
        if (ColumnType.isArray(sizeType)) {
            final int sizeDims = ColumnType.decodeWeakArrayDimensionality(sizeType);
            if (sizeDims != 1 || ColumnType.decodeArrayElementType(sizeType) != ColumnType.DOUBLE) {
                throw SqlException.$(sizePos, "size array argument must be DOUBLE[]");
            }
        } else if (!ColumnType.isSameOrBuiltInWideningCast(sizeType, ColumnType.LONG)) {
            throw SqlException.$(sizePos, "size must be an integer or a DOUBLE[] array");
        }

        for (int i = 0; i < nArrays; i++) {
            final int argIndex = 2 + i;
            final int fillerPos = argPositions.getQuick(argIndex);
            final int fillerType = args.getQuick(argIndex).getDataType();
            if (ColumnType.isArray(fillerType)) {
                final int fillerDims = ColumnType.decodeWeakArrayDimensionality(fillerType);
                if (fillerDims != 1 || ColumnType.decodeArrayElementType(fillerType) != ColumnType.DOUBLE) {
                    throw SqlException.$(fillerPos, "filler array argument must be DOUBLE[]");
                }
            } else if (!ColumnType.isSameOrBuiltInWideningCast(fillerType, ColumnType.DOUBLE)) {
                throw SqlException.$(fillerPos, "filler must be a numeric value or a DOUBLE[] array");
            }
        }

        return ColumnType.encodeArrayType(ColumnType.DOUBLE, nArrays == 1 ? 1 : 2);
    }

    public static final class Shape {
        private final boolean[] fillerIsArray;
        private final int nArrays;
        private final boolean sizeIsArray;
        private final int type;

        private Shape(int nArrays, boolean sizeIsArray, boolean[] fillerIsArray, int type) {
            this.nArrays = nArrays;
            this.sizeIsArray = sizeIsArray;
            this.fillerIsArray = fillerIsArray;
            this.type = type;
        }

        public ArrayView build(DirectArray array, Inputs input, Record record, int sizePos, int position) {
            return BuildArrayFunctionFactory.build(array, type, nArrays, sizeIsArray, fillerIsArray, input, record, sizePos, position);
        }
    }

    public interface Inputs {
        ArrayView array(int index, Record record);

        long size(Record record);

        double value(int index, Record record);
    }

    private static ArrayView build(DirectArray array, int type, int nArrays, boolean sizeIsArray, boolean[] fillerIsArray,
                                   Inputs input, Record rec, int sizePos, int position) {
        // evaluate size
        int size;
        if (sizeIsArray) {
            ArrayView sizeArr = input.array(1, rec);
            if (sizeArr.isNull()) {
                array.ofNull();
                return array;
            }
            size = sizeArr.getCardinality();
            if (size > ArrayView.DIM_MAX_LEN) {
                throw CairoException.nonCritical().position(sizePos)
                        .put("size exceeds maximum [size=").put(size)
                        .put(", max=").put(ArrayView.DIM_MAX_LEN).put(']');
            }
        } else {
            long sizeLong = input.size(rec);
            if (sizeLong == Numbers.LONG_NULL) {
                array.ofNull();
                return array;
            }
            if (sizeLong < 0) {
                throw CairoException.nonCritical().position(sizePos)
                        .put("size must not be negative [size=").put(sizeLong).put(']');
            }
            if (sizeLong > ArrayView.DIM_MAX_LEN) {
                throw CairoException.nonCritical().position(sizePos)
                        .put("size exceeds maximum [size=").put(sizeLong)
                        .put(", max=").put(ArrayView.DIM_MAX_LEN).put(']');
            }
            size = (int) sizeLong;
        }

        // set up shape (setType reinitializes the shape list after a prior ofNull)
        array.setType(type);
        if (nArrays == 1) {
            array.setDimLen(0, size);
        } else {
            array.setDimLen(0, nArrays);
            array.setDimLen(1, size);
        }
        array.applyShape(position);

        // populate data
        MemoryA mem = array.startMemoryA();
        for (int i = 0; i < nArrays; i++) {
            if (fillerIsArray[i]) {
                ArrayView src = input.array(i + 2, rec);
                if (src.isNull()) {
                    for (int j = 0; j < size; j++) {
                        mem.putDouble(Double.NaN);
                    }
                } else {
                    int srcLen = src.getCardinality();
                    if (srcLen == size) {
                        // bulk copy when sizes match
                        src.appendDataToMem(mem);
                    } else {
                        int copyLen = Math.min(srcLen, size);
                        for (int j = 0; j < copyLen; j++) {
                            mem.putDouble(src.getDouble(j));
                        }
                        for (int j = copyLen; j < size; j++) {
                            mem.putDouble(Double.NaN);
                        }
                    }
                }
            } else {
                double val = input.value(i + 2, rec);
                for (int j = 0; j < size; j++) {
                    mem.putDouble(val);
                }
            }
        }
        return array;
    }

    private static class BuildArrayFunc extends ArrayFunction implements MultiArgFunction, Inputs {
        private final int sizePos;
        private final Shape shape;
        private final @NotNull ObjList<Function> args;
        private DirectArray array;
        private final int position;

        BuildArrayFunc(
                CairoConfiguration configuration,
                @NotNull ObjList<Function> args,
                int sizePos,
                Shape shape,
                int position
        ) {
            try {
                this.args = args;
                this.sizePos = sizePos;
                this.shape = shape;
                this.type = shape.type;
                this.position = position;
                this.array = new DirectArray(configuration);
                this.array.setType(shape.type);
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
        public ArrayView array(int index, Record record) {
            return args.getQuick(index).getArray(record);
        }

        @Override
        public long size(Record record) {
            return args.getQuick(1).getLong(record);
        }

        @Override
        public double value(int index, Record record) {
            return args.getQuick(index).getDouble(record);
        }

        @Override
        public void close() {
            array = Misc.free(array);
            MultiArgFunction.super.close();
        }

        @Override
        public ArrayView getArray(Record rec) {
            return shape.build(array, this, rec, sizePos, position);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("array_build").val('(');
            for (int i = 0, n = args.size(); i < n; i++) {
                if (i > 0) {
                    sink.val(',');
                }
                sink.val(args.getQuick(i));
            }
            sink.val(')');
        }
    }
}
