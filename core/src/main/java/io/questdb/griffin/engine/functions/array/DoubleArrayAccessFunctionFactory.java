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
import io.questdb.cairo.arr.DerivedArrayView;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class DoubleArrayAccessFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int resultType = validateBoundAndResolveType(args, argPositions, bindContext);
        if (ColumnType.isArray(resultType)) {
            return null;
        }
        boolean hasNullIndex = false;
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            if (isIndexArg(arg.getDataType())) {
                if (!(arg instanceof ConstantExpression constant)) {
                    return null;
                }
                if (constant.getLong() == Numbers.LONG_NULL) {
                    hasNullIndex = true;
                }
            }
        }
        BoundExpression arrayExpr = args.getQuick(0);
        while (arrayExpr instanceof FunctionExpression inner
                && inner.getOverload() != null
                && inner.getOverload().getFactory() instanceof DoubleArrayAccessFunctionFactory
                && canInlineSlice(inner)) {
            for (int i = 1, n = inner.getArgumentCount(); i < n; i++) {
                final BoundExpression arg = inner.argumentAt(i);
                if (isIndexArg(arg.getDataType())) {
                    if (!(arg instanceof ConstantExpression constant)) {
                        return null;
                    }
                    if (constant.getLong() == Numbers.LONG_NULL) {
                        hasNullIndex = true;
                    }
                }
            }
            arrayExpr = inner.argumentAt(0);
        }
        if (hasNullIndex) {
            return bindContext.nullConstant(ColumnType.DOUBLE, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        int resultNDims = ColumnType.decodeWeakArrayDimensionality(argTypes.getQuick(0));
        if (resultNDims == -1) {
            return ColumnType.UNDEFINED;
        }
        for (int i = 1, n = argTypes.size(); i < n; i++) {
            if (isIndexArg(argTypes.getQuick(i))) {
                resultNDims--;
            }
        }
        if (resultNDims < 0) {
            return ColumnType.UNDEFINED;
        }
        return resultNDims == 0 ? ColumnType.DOUBLE : ColumnType.encodeArrayType(ColumnType.DOUBLE, resultNDims);
    }

    /**
     * NULL when the array is and every index and range is constant, which binding validates.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        if (argValues.getQuick(0) != NullValue.NULL) {
            return NullValue.UNKNOWN;
        }
        for (int i = 1, n = args.size(); i < n; i++) {
            if (!(args.getQuick(i) instanceof ConstantExpression)) {
                return NullValue.UNKNOWN;
            }
        }
        return NullValue.NULL;
    }

    @Override
    public String getSignature() {
        return "[](D[]LV)";
    }

    /**
     * An index that is not constant fails when it is zero or out of the INT range, as does a constant index of zero
     * and a slice bound that is not constant when it is zero; code generation checks constant slice bounds.
     */
    @Override
    public boolean isFallible(@Transient ObjList<BoundExpression> args) {
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            if (ColumnType.isInterval(arg.getDataType()) ? !arg.isConstant() : !(arg instanceof ConstantExpression index) || index.isZero()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        validateIndexArgs(args, argPositions);

        Function arrayArg = args.getQuick(0);
        ObjList<Function> argsCopy = null;
        IntList argPositionsCopy = null;
        // If the array argument is another array slicing function, and if all its arguments are indexes
        // (not ranges for slicing), we can inline it into this function by prepending all its args to
        // our args, and by using its array argument as our array argument.
        if (arrayArg instanceof SliceDoubleArrayFunction sliceFn) {
            boolean canInline = true;
            final ObjList<Function> rangeArgs = sliceFn.allArgs;
            for (int n = rangeArgs.size(), i = 0; i < n; i++) {
                if (ColumnType.isInterval(rangeArgs.getQuick(i).getType())) {
                    canInline = false;
                    break;
                }
            }
            if (canInline) {
                arrayArg = sliceFn.arrayArg;
                argsCopy = new ObjList<>(rangeArgs.size() + args.size());
                argsCopy.addAll(rangeArgs); // rangeArgs includes sliceFn.arrayArg
                argPositionsCopy = new IntList();
                argPositionsCopy.addAll(sliceFn.allArgPositions); // includes sliceFn.arrayArg's position
                for (int i = 1, n = args.size(); i < n; i++) {
                    argsCopy.add(args.getQuick(i));
                    argPositionsCopy.add(argPositions.getQuick(i));
                }
            }
        }
        if (argsCopy == null) {
            argsCopy = new ObjList<>(args);
            argPositionsCopy = new IntList(argPositions);
        }

        final int nDims = ColumnType.decodeWeakArrayDimensionality(arrayArg.getType());
        if (nDims == -1) {
            throw SqlException.position(argPositions.get(0)).put("array bind variable access is not supported");
        }
        final int nArgs = argsCopy.size() - 1;
        if (nArgs > nDims) {
            final int prefix = arrayArg instanceof IndexedSlice slice ? slice.indexPrefix() : 0;
            throw SqlException
                    .position(argPositions.get(Math.min(nDims + prefix, argPositions.size() - 1)))
                    .put("too many array access arguments [nDims=").put(nDims + prefix)
                    .put(", nArgs=").put(nArgs + prefix)
                    .put(']');
        }
        boolean indexArgsAreConstant = true;
        for (int i = 1, n = argsCopy.size(); i < n; i++) {
            final Function arg = argsCopy.getQuick(i);
            if (isIndexArg(arg.getType()) && !arg.isConstant()) {
                indexArgsAreConstant = false;
            }
        }
        final int type = getResultType(ResultTypes.argTypes(argsCopy));
        if (ColumnType.isArray(type)) {
            return new SliceDoubleArrayFunction(arrayArg, type, argsCopy, argPositionsCopy);
        }
        if (!indexArgsAreConstant) {
            return new AccessDoubleArrayFunction(arrayArg, argsCopy, argPositionsCopy);
        }

        // result is scalar, all args are constant index args
        final IntList indexArgs = new IntList(argsCopy.size() - 1);
        boolean isFirstElement = true;
        for (int i = 1, n = argsCopy.size(); i < n; i++) {
            long index;
            try (Function arg = argsCopy.getQuick(i)) {
                index = arg.getLong(null);
            }
            if (index == Numbers.LONG_NULL) {
                for (int j = i + 1; j < n; j++) {
                    Misc.free(argsCopy.getQuick(j));
                }
                // The constant keeps no argument, so this branch owns them all. arrayArg may be a
                // constant array literal holding native memory, so failing to close it leaks.
                Misc.free(arrayArg);
                return DoubleConstant.NULL;
            }
            indexArgs.add((int) index);
            if (index != 1) {
                isFirstElement = false;
            }
        }
        if (isFirstElement) {
            return new AccessDoubleArrayFirstElementFunction(arrayArg, indexArgs.size());
        }
        argPositionsCopy.removeIndex(0); // remove arrayArg's position
        return new AccessDoubleArrayConstantIndexFunction(arrayArg, indexArgs, argPositionsCopy);
    }

    public interface IndexedSlice {
        int indexPrefix();
    }

    public interface Indexes {
        boolean isRange(int index);

        Interval range(int index, Record record);

        long value(int index, Record record);
    }

    private record FunctionIndexes(ObjList<Function> args) implements Indexes {
        @Override
        public boolean isRange(int index) {
            return ColumnType.isInterval(args.getQuick(index).getType());
        }

        @Override
        public Interval range(int index, Record record) {
            return args.getQuick(index).getInterval(record);
        }

        @Override
        public long value(int index, Record record) {
            return args.getQuick(index).getLong(record);
        }
    }

    public static double element(ArrayView array, Indexes indices, IntList positions, Record rec) {
        if (array.isNull()) {
            return Double.NaN;
        }
        int flatIndex = 0;
        for (int i = 1, n = positions.size(); i < n; i++) {
            long pgIndexAtDimLong = indices.value(i, rec);
            if (pgIndexAtDimLong == Numbers.LONG_NULL) {
                return Double.NaN;
            }
            if (pgIndexAtDimLong == 0) {
                throw CairoException.nonCritical()
                        .position(positions.getQuick(i))
                        .put("array index must be non-zero [dim=").put(i)
                        .put(", index=").put(pgIndexAtDimLong)
                        .put(']');
            }
            int pgIndexAtDim = (int) pgIndexAtDimLong;
            if (pgIndexAtDim != pgIndexAtDimLong) {
                throw CairoException.nonCritical().position(positions.getQuick(i))
                        .put("int overflow on array index [dim=").put(i)
                        .put(", index=").put(pgIndexAtDimLong)
                        .put(']');
            }
            int indexDelta = flatIndexDelta(array, i - 1, pgIndexAtDim);
            if (indexDelta == Numbers.INT_NULL) {
                return Double.NaN;
            }
            flatIndex += indexDelta;
        }
        return array.getDouble(flatIndex);
    }

    public static ArrayView slice(ArrayView array, DerivedArrayView derivedArray, Indexes indices, IntList positions, Record rec) {
        derivedArray.of(array);
        if (derivedArray.isNull()) {
            return derivedArray;
        }
        int dim = 0;
        for (int i = 1, n = positions.size(); i < n; i++) {
            final int argPos = positions.getQuick(i);
            final int dimLen = derivedArray.getDimLen(dim);
            if (indices.isRange(i)) {
                Interval range = indices.range(i, rec);
                long loLong = range.getLo();
                long hiLong = range.getHi();
                if (loLong == Numbers.LONG_NULL || hiLong == Numbers.LONG_NULL) {
                    derivedArray.ofNull();
                    return derivedArray;
                }
                int lo = toIndex(loLong, dim, dimLen, argPos, "lower");
                int hi = toIndex(hiLong, dim, dimLen, argPos, "upper");
                derivedArray.slice(dim++, lo, hi);
            } else {
                long pgIndexLong = indices.value(i, rec);
                if (pgIndexLong == Numbers.LONG_NULL) {
                    derivedArray.ofNull();
                    return derivedArray;
                }
                if (pgIndexLong == 0) {
                    throw CairoException.nonCritical()
                            .position(argPos)
                            .put("array index must be non-zero [dim=").put(dim + 1)
                            .put(", index=").put(pgIndexLong)
                            .put(']');
                }
                int pgIndex = (int) pgIndexLong;
                if (pgIndex != pgIndexLong) {
                    throw CairoException.nonCritical().position(argPos)
                            .put("int overflow on array index [dim=").put(i)
                            .put(", index=").put(pgIndexLong)
                            .put(']');
                }
                int index;
                if (pgIndex < 0) {
                    index = pgIndex + dimLen; // This automatically accounts for 1-based indexing
                    if (index < 0) {
                        derivedArray.ofNull();
                        return derivedArray;
                    }
                } else {
                    // Decrement the index in the argument because Postgres uses 1-based array indexing
                    index = pgIndex - 1;
                }
                derivedArray.subArray(dim, index);
                if (derivedArray.isNull()) {
                    return derivedArray;
                }
            }
        }
        return derivedArray;
    }

    private static int toIndex(long indexLong, int dim, int dimLen, int argPos, String boundName) {
        if (indexLong == Long.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        // the "a:b" operator only accepts INT, guaranteeing narrowing cast success
        int index = (int) indexLong;
        assert index == indexLong : "int overflow on interval " + boundName + " bound: " + indexLong;
        if (index < 0) {
            index += dimLen; // This automatically accounts for 1-based indexing
            if (index < 0) {
                index = 0;
            }
        } else if (index > 0) {
            // Decrement the index in the argument because Postgres uses 1-based array indexing
            index--;
        } else {
            throw CairoException.nonCritical()
                    .position(argPos)
                    .put("array slice bounds must be non-zero [dim=").put(dim + 1)
                    .put(", ")
                    .put(boundName)
                    .put("Bound=").put(index)
                    .put(']');
        }
        return index;
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return validateBoundAndResolveType(args, argPositions, bindContext);
    }

    private static void validateBoundIndexArgs(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        for (int i = 1, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int argType = arg.getDataType();
            if (!isIndexArg(argType) && argType != ColumnType.INTERVAL_RAW) {
                throw SqlException.position(argPositions.get(i))
                        .put("invalid type for array access [type=").put(ColumnType.nameOf(argType)).put(']');
            }
            if (!(arg instanceof ConstantExpression constant)) {
                continue;
            }
            if (ColumnType.isInterval(argType)) {
                final long lo = constant.getLongValue();
                final long hi = constant.getIntervalHi();
                if (lo == 0 || hi == 0) {
                    throw SqlException.position(argPositions.getQuick(i))
                            .put("array slice bounds must be non-zero [dim=").put(i)
                            .put(", lowerBound=").put(lo)
                            .put(", upperBound=").put(hi)
                            .put(']');
                }
            } else {
                final long indexLong = constant.getLong();
                if (indexLong == Numbers.LONG_NULL) {
                    continue;
                }
                final int index = (int) indexLong;
                if (index != indexLong) {
                    throw SqlException.position(argPositions.getQuick(i))
                            .put("int overflow on array index [dim=").put(i)
                            .put(", index=").put(indexLong)
                            .put(']');
                }
            }
        }
    }

    private int validateBoundAndResolveType(
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        validateBoundIndexArgs(args, argPositions);
        BoundExpression arrayExpr = args.getQuick(0);
        int extraArgs = 0;
        while (arrayExpr instanceof FunctionExpression inner
                && inner.getOverload() != null
                && inner.getOverload().getFactory() instanceof DoubleArrayAccessFunctionFactory
                && canInlineSlice(inner)) {
            extraArgs += inner.getArgumentCount() - 1;
            arrayExpr = inner.argumentAt(0);
        }
        final int nDims = ColumnType.decodeWeakArrayDimensionality(arrayExpr.getDataType());
        if (nDims == -1) {
            throw SqlException.position(argPositions.get(0)).put("array bind variable access is not supported");
        }
        final int nArgs = extraArgs + args.size() - 1;
        if (nArgs > nDims) {
            final int offendingArg = Math.min(nDims, argPositions.size() - 1);
            throw SqlException
                    .position(argPositions.get(offendingArg))
                    .put("too many array access arguments [nDims=").put(nDims)
                    .put(", nArgs=").put(nArgs)
                    .put(']');
        }
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0, n = args.size(); i < n; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        return getResultType(argTypes);
    }

    private static boolean canInlineSlice(FunctionExpression inner) {
        for (int i = 1, n = inner.getArgumentCount(); i < n; i++) {
            if (ColumnType.isInterval(inner.argumentAt(i).getDataType())) {
                return false;
            }
        }
        return true;
    }

    private static boolean allPositive(IntList indices) {
        for (int i = 0, n = indices.size(); i < n; i++) {
            if (indices.getQuick(i) <= 0) {
                return false;
            }
        }
        return true;
    }

    private static int flatIndexDelta(ArrayView array, int dim, int pgIndexAtDim) {
        int strideAtDim = array.getStride(dim);
        int dimLen = array.getDimLen(dim);
        int indexAtDim;
        if (pgIndexAtDim < 0) {
            indexAtDim = pgIndexAtDim + dimLen; // This automatically accounts for 1-based indexing
        } else {
            // Decrement the index in the argument because Postgres uses 1-based array indexing
            indexAtDim = pgIndexAtDim - 1;
        }
        if (indexAtDim < 0 || indexAtDim >= dimLen) {
            return Numbers.INT_NULL;
        }
        return strideAtDim * indexAtDim;
    }

    private static boolean isIndexArg(int argType) {
        return ColumnType.isSameOrBuiltInWideningCast(argType, ColumnType.LONG);
    }

    private static void validateIndexArgs(ObjList<Function> args, IntList argPositions) throws SqlException {
        for (int i = 1, n = args.size(); i < n; i++) {
            Function arg = args.getQuick(i);
            int argType = arg.getType();
            if (!isIndexArg(argType) && argType != ColumnType.INTERVAL_RAW) {
                throw SqlException.position(argPositions.get(i))
                        .put("invalid type for array access [type=").put(ColumnType.nameOf(argType)).put(']');
            }
            if (!arg.isConstant()) {
                continue;
            }
            if (ColumnType.isInterval(argType)) {
                Interval range = arg.getInterval(null);
                long lo = range.getLo();
                long hi = range.getHi();
                if (lo == 0 || hi == 0) {
                    throw SqlException.position(argPositions.getQuick(i))
                            .put("array slice bounds must be non-zero [dim=").put(i)
                            .put(", lowerBound=").put(lo)
                            .put(", upperBound=").put(hi)
                            .put(']');
                }
            } else {
                long indexLong = arg.getLong(null);
                if (indexLong == Numbers.LONG_NULL) {
                    continue;
                }
                int index = (int) indexLong;
                if (index != indexLong) {
                    throw SqlException.position(argPositions.getQuick(i))
                            .put("int overflow on array index [dim=").put(i)
                            .put(", index=").put(indexLong)
                            .put(']');
                }
            }
        }
    }

    private static class AccessDoubleArrayConstantIndexFunction extends DoubleFunction implements UnaryFunction {
        private final Function arrayArg;
        private final int columnIndex;
        private final int columnType;
        private final int idx0;
        private final int idx1;
        private final IntList indexArgPositions;
        private final IntList indexArgs;

        private AccessDoubleArrayConstantIndexFunction(Function arrayArg, IntList indexArgs, IntList indexArgPositions) {
            this.arrayArg = arrayArg;
            this.indexArgs = indexArgs;
            this.indexArgPositions = indexArgPositions;
            if (arrayArg instanceof ColumnFunction cf && indexArgs.size() <= 2 && allPositive(indexArgs)) {
                // column fast path: 1D or 2D, all positive indices
                this.columnIndex = cf.getColumnIndex();
                this.columnType = arrayArg.getType();
                this.idx0 = indexArgs.getQuick(0) - 1;
                this.idx1 = indexArgs.size() == 2 ? indexArgs.getQuick(1) - 1 : 0;
            } else {
                this.columnIndex = -1;
                this.columnType = 0;
                this.idx0 = -1;
                this.idx1 = -1;
            }
        }

        @Override
        public Function getArg() {
            return arrayArg;
        }

        @Override
        public double getDouble(Record rec) {
            if (columnIndex >= 0) {
                return rec.getArrayDouble1d2d(columnIndex, columnType, idx0, idx1);
            }
            ArrayView array = arrayArg.getArray(rec);
            if (array.isNull()) {
                return Double.NaN;
            }
            int flatIndex = 0;
            for (int dim = 0, n = indexArgs.size(); dim < n; dim++) {
                int pgIndexAtDim = indexArgs.get(dim);
                if (pgIndexAtDim == 0) {
                    throw CairoException.nonCritical()
                            .position(indexArgPositions.get(dim))
                            .put("array index must be non-zero [dim=").put(dim + 1)
                            .put(", index=").put(pgIndexAtDim)
                            .put(']');
                }
                int indexDelta = flatIndexDelta(array, dim, pgIndexAtDim);
                if (indexDelta == Numbers.INT_NULL) {
                    return Double.NaN;
                }
                flatIndex += indexDelta;
            }
            return array.getDouble(flatIndex);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arrayArg).val('[');
            String comma = "";
            for (int n = indexArgs.size(), i = 0; i < n; i++) {
                sink.val(comma).val(indexArgs.getQuick(i));
                comma = ",";
            }
            sink.val(']');
        }
    }

    /**
     * Optimized function to access the first element of an array (all indices are 1).
     * When the array argument is a column and the array is 1D or 2D, bypasses full
     * <code>ArrayView</code> construction and reads directly from the AUX/data pages
     * via {@link Record#getArrayDouble1d2d}.
     */
    private static class AccessDoubleArrayFirstElementFunction extends DoubleFunction implements UnaryFunction {
        private final Function arrayArg;
        private final int columnIndex;
        private final int columnType;
        private final int nDims;

        private AccessDoubleArrayFirstElementFunction(Function arrayArg, int nDims) {
            this.arrayArg = arrayArg;
            this.nDims = nDims;
            if (nDims <= 2 && arrayArg instanceof ColumnFunction cf) {
                this.columnIndex = cf.getColumnIndex();
                this.columnType = arrayArg.getType();
            } else {
                this.columnIndex = -1;
                this.columnType = 0;
            }
        }

        @Override
        public Function getArg() {
            return arrayArg;
        }

        @Override
        public double getDouble(Record rec) {
            if (columnIndex >= 0) {
                return rec.getArrayDouble1d2d(columnIndex, columnType, 0, 0);
            }
            ArrayView array = arrayArg.getArray(rec);
            if (array.isNull() || array.isEmpty()) {
                return Double.NaN;
            }
            return array.getDouble(0);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arrayArg).val('[');
            for (int i = 0; i < nDims; i++) {
                if (i > 0) {
                    sink.val(',');
                }
                sink.val(1);
            }
            sink.val(']');
        }
    }

    private static class AccessDoubleArrayFunction extends DoubleFunction implements MultiArgFunction {
        private final Indexes indices;
        private final IntList allArgPositions;
        private final ObjList<Function> allArgs; // holds [arrayArg, indexArgs...]
        private final Function arrayArg;

        private AccessDoubleArrayFunction(Function arrayArg, ObjList<Function> allArgs, IntList allArgPositions) {
            this.arrayArg = arrayArg;
            this.indices = new FunctionIndexes(allArgs);
            this.allArgs = allArgs;
            this.allArgPositions = allArgPositions;
        }

        @Override
        public ObjList<Function> args() {
            return allArgs;
        }

        @Override
        public double getDouble(Record rec) {
            return element(arrayArg.getArray(rec), indices, allArgPositions, rec);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arrayArg).val('[');
            String comma = "";
            for (int i = 1, n = allArgs.size(); i < n; i++) {
                sink.val(comma).val(allArgs.getQuick(i));
                comma = ",";
            }
            sink.val(']');
        }
    }

    private static class SliceDoubleArrayFunction extends ArrayFunction implements MultiArgFunction {
        private final Indexes indices;
        private final IntList allArgPositions;
        private final ObjList<Function> allArgs; // holds [arrayArg, rangeArgs...]
        private final Function arrayArg;
        private final DerivedArrayView derivedArray = new DerivedArrayView();

        public SliceDoubleArrayFunction(Function arrayArg, int type, ObjList<Function> allArgs, IntList allArgPositions) {
            this.arrayArg = arrayArg;
            this.indices = new FunctionIndexes(allArgs);
            this.allArgs = allArgs;
            this.allArgPositions = allArgPositions;
            this.type = type;
        }

        @Override
        public ObjList<Function> args() {
            return allArgs;
        }

        @Override
        public ArrayView getArray(Record rec) {
            return slice(arrayArg.getArray(rec), derivedArray, indices, allArgPositions, rec);
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(arrayArg).val('[');
            String comma = "";
            for (int i = 1, n = allArgs.size(); i < n; i++) {
                sink.val(comma).val(allArgs.getQuick(i));
                comma = ",";
            }
            sink.val(']');
        }


    }
}
