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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.ArrayFunction;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class RndDoubleArrayFunctionFactory implements FunctionFactory {
    private static final int MAX_DIM_LEN = 16;

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int nDims = validateBoundArgs(args, argPositions);
        if (nDims == 0) {
            return bindContext.nullConstant(ColumnType.NULL, position);
        }
        return null;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return "rnd_double_array(lv)";
    }

    @Override
    public boolean isRandom() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return newFunction(position, args, argPositions, configuration);
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) {
        return ColumnType.LONG;
    }

    @Override
    public int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) {
        return ColumnType.LONG;
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int nDims = validateBoundArgs(args, argPositions);
        return nDims == 0 ? ColumnType.NULL : ColumnType.encodeArrayType(ColumnType.DOUBLE, nDims);
    }

    private static Function newFunction(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration
    ) throws SqlException {
        // The following forms are supported:
        // - rnd_double_array(nDims) - 1 arg, generates random dim lengths up to 16 and random element values. No NaNs.
        // - rnd_double_array(nDims, nanRate) - 2 args, generates random dim lengths up to 16 and random element values. NaN frequency is using (rndInt() % nanRate == 0)
        // - rnd_double_array(nDims, nanRate, maxDimLength) - 3 args, same as the previous, except maxDimLen is not 16 but whatever is provided as the arg
        // - rnd_double_array(nDims, nanRate, 0, dim1Len, dim2Len, dim3Len, ...) - 4+ args - generates fixed size array with random elements, NaN rate is as the above

        final int nDims = validateAndGetArg(args, argPositions, 0, "nDims", true);
        if (nDims > ColumnType.ARRAY_NDIMS_LIMIT) {
            throw SqlException.$(argPositions.getQuick(0), "maximum for nDims is ").put(ColumnType.ARRAY_NDIMS_LIMIT)
                    .put(" [nDims=").put(nDims).put(']');
        }
        if (nDims == 0) {
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, args));
            return NullConstant.NULL;
        }
        if (args.size() == 1) {
            final Function function = new RndDimLenFunc(configuration, nDims, 0, null, 0, MAX_DIM_LEN, null, 0, position);
            return freeUnusedArgs(args, function);
        }

        final int nanRate = validateAndGetArg(args, argPositions, 1, "nanRate", false);
        final Function nanRateFunc = nanRate < 0 ? args.getQuick(1) : null;
        final int nanRatePos = argPositions.getQuick(1);
        if (args.size() == 2) {
            final Function function = new RndDimLenFunc(
                    configuration,
                    nDims,
                    Math.max(nanRate, 0),
                    nanRateFunc,
                    nanRatePos,
                    MAX_DIM_LEN,
                    null,
                    0,
                    position
            );
            if (nanRateFunc != null) {
                args.setQuick(1, null);
            }
            return freeUnusedArgs(args, function);
        }

        final int maxDimLen = validateAndGetArg(args, argPositions, 2, "maxDimLength", false);
        final Function maxDimLenFunc = maxDimLen < 0 ? args.getQuick(2) : null;
        final int maxDimLenPos = argPositions.getQuick(2);
        if (args.size() == 3) {
            if (maxDimLen == 0) {
                throw SqlException.$(maxDimLenPos, "maxDimLength must be a positive integer [maxDimLength=").put(maxDimLen).put(']');
            }
            final Function function = new RndDimLenFunc(
                    configuration,
                    nDims,
                    Math.max(nanRate, 0),
                    nanRateFunc,
                    nanRatePos,
                    Math.max(maxDimLen, 1),
                    maxDimLenFunc,
                    maxDimLenPos,
                    position
            );
            if (nanRateFunc != null) {
                args.setQuick(1, null);
            }
            if (maxDimLenFunc != null) {
                args.setQuick(2, null);
            }
            return freeUnusedArgs(args, function);
        }

        if (args.size() < nDims + 3) {
            throw SqlException.$(argPositions.getQuick(args.size() - 1), "not enough dim lengths [nDims=").put(nDims)
                    .put(", nDimLengths=").put(args.size() - 3).put(']');
        }
        if (args.size() > nDims + 3) {
            throw SqlException.$(argPositions.getQuick(nDims + 3), "too many dim lengths [nDims=").put(nDims)
                    .put(", nDimLengths=").put(args.size() - 3).put(']');
        }

        final IntList dimLens = new IntList(nDims);
        ObjList<Function> dimLenFuncs = null;
        IntList dimLenPositions = null;
        for (int i = 3, n = args.size(); i < n; i++) {
            final int dimLen = validateAndGetArg(args, argPositions, i, "dimLength", false);
            if (dimLen < 0) {
                if (dimLenFuncs == null) {
                    dimLenFuncs = new ObjList<>(nDims);
                    dimLenFuncs.setPos(nDims);
                    dimLenPositions = new IntList(nDims);
                    dimLenPositions.setPos(nDims);
                }
                dimLenFuncs.setQuick(i - 3, args.getQuick(i));
                dimLenPositions.setQuick(i - 3, argPositions.getQuick(i));
                dimLens.add(0);
            } else {
                dimLens.add(dimLen);
            }
        }

        final Function function = new FixDimLenFunc(
                configuration,
                nDims,
                Math.max(nanRate, 0),
                nanRateFunc,
                nanRatePos,
                maxDimLenFunc,
                maxDimLenPos,
                dimLens,
                dimLenFuncs,
                dimLenPositions,
                position
        );
        if (nanRateFunc != null) {
            args.setQuick(1, null);
        }
        if (maxDimLenFunc != null) {
            args.setQuick(2, null);
        }
        if (dimLenFuncs != null) {
            for (int i = 0; i < nDims; i++) {
                if (dimLenFuncs.getQuick(i) != null) {
                    args.setQuick(i + 3, null);
                }
            }
        }
        return freeUnusedArgs(args, function);
    }

    private static Function freeUnusedArgs(ObjList<Function> args, Function function) {
        final Throwable cleanupFailure = Misc.freeObjListBestEffort(null, args);
        if (cleanupFailure != null) {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(cleanupFailure, function));
        }
        return function;
    }

    private static int validateAndGetArg(
            ObjList<Function> args,
            IntList argPositions,
            int argIndex,
            String argName,
            boolean mustBeConstant
    ) throws SqlException {
        final Function arg = args.getQuick(argIndex);
        final int argPosition = argPositions.getQuick(argIndex);
        if (!ColumnType.isSameOrBuiltInWideningCast(arg.getType(), ColumnType.LONG)) {
            throw SqlException.$(argPosition, argName).put(" must be an integer");
        }
        if (arg.isConstant()) {
            return validateArgValue(arg.getLong(null), argPosition, argName);
        }
        if (!mustBeConstant && arg.isRuntimeConstant()) {
            return -1;
        }
        throw SqlException.$(argPosition, "constant expected");
    }

    private static int validateAndGetBoundArg(
            ObjList<BoundExpression> args,
            IntList argPositions,
            int argIndex,
            String argName,
            boolean mustBeConstant
    ) throws SqlException {
        final BoundExpression arg = args.getQuick(argIndex);
        final int argPosition = argPositions.getQuick(argIndex);
        if (!ColumnType.isSameOrBuiltInWideningCast(arg.getDataType(), ColumnType.LONG)) {
            throw SqlException.$(argPosition, argName).put(" must be an integer");
        }
        if (arg instanceof ConstantExpression constant) {
            return validateArgValue(constant.getLong(), argPosition, argName);
        }
        if (!mustBeConstant && arg.isRuntimeConstant()) {
            return -1;
        }
        throw SqlException.$(argPosition, "constant expected");
    }

    private static int validateArgValue(long valueLong, int argPosition, String argName) throws SqlException {
        if (valueLong < 0 || valueLong > Integer.MAX_VALUE) {
            throw SqlException.$(argPosition, "invalid ").put(argName).put(" [").put(argName)
                    .put('=').put(valueLong).put(']');
        }
        return (int) valueLong;
    }

    private static int validateBoundArgs(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        final int nDims = validateAndGetBoundArg(args, argPositions, 0, "nDims", true);
        if (nDims > ColumnType.ARRAY_NDIMS_LIMIT) {
            throw SqlException.$(argPositions.getQuick(0), "maximum for nDims is ").put(ColumnType.ARRAY_NDIMS_LIMIT)
                    .put(" [nDims=").put(nDims).put(']');
        }
        if (nDims == 0 || args.size() == 1) {
            return nDims;
        }
        validateAndGetBoundArg(args, argPositions, 1, "nanRate", false);
        if (args.size() == 2) {
            return nDims;
        }
        final int maxDimLen = validateAndGetBoundArg(args, argPositions, 2, "maxDimLength", false);
        if (args.size() == 3) {
            if (maxDimLen == 0) {
                throw SqlException.$(argPositions.getQuick(2), "maxDimLength must be a positive integer [maxDimLength=").put(maxDimLen).put(']');
            }
            return nDims;
        }
        if (args.size() < nDims + 3) {
            throw SqlException.$(argPositions.getQuick(args.size() - 1), "not enough dim lengths [nDims=").put(nDims)
                    .put(", nDimLengths=").put(args.size() - 3).put(']');
        }
        if (args.size() > nDims + 3) {
            throw SqlException.$(argPositions.getQuick(nDims + 3), "too many dim lengths [nDims=").put(nDims)
                    .put(", nDimLengths=").put(args.size() - 3).put(']');
        }
        for (int i = 3, n = args.size(); i < n; i++) {
            validateAndGetBoundArg(args, argPositions, i, "dimLength", false);
        }
        return nDims;
    }

    private static class FixDimLenFunc extends ArrayFunction {
        private final @Nullable ObjList<Function> dimLenFuncs;
        private final @Nullable IntList dimLenPositions;
        private final IntList dimLens;
        private final @Nullable Function maxDimLenFunc;
        private final int maxDimLenPos;
        private final int nDims;
        private final @Nullable Function nanRateFunc;
        private final int nanRatePos;
        private final int position;
        private DirectArray array;
        private int nanRate;
        private Rnd rnd;

        public FixDimLenFunc(
                CairoConfiguration configuration,
                int nDims,
                int nanRate,
                @Nullable Function nanRateFunc,
                int nanRatePos,
                @Nullable Function maxDimLenFunc,
                int maxDimLenPos,
                IntList dimLens,
                @Nullable ObjList<Function> dimLenFuncs,
                @Nullable IntList dimLenPositions,
                int position
        ) {
            try {
                this.array = new DirectArray(configuration);
                this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, nDims);
                this.array.setType(type);
            } catch (Throwable th) {
                this.array = Misc.free(array);
                throw th;
            }
            this.nanRate = nanRate;
            this.nanRateFunc = nanRateFunc;
            this.nanRatePos = nanRatePos;
            this.maxDimLenFunc = maxDimLenFunc;
            this.maxDimLenPos = maxDimLenPos;
            this.nDims = nDims;
            this.dimLens = dimLens;
            this.dimLenFuncs = dimLenFuncs;
            this.dimLenPositions = dimLenPositions;
            this.position = position;
        }

        @Override
        public void close() {
            this.array = Misc.free(array);
            Throwable error = Misc.freeBestEffort(null, nanRateFunc);
            error = Misc.freeBestEffort(error, maxDimLenFunc);
            error = Misc.freeObjListBestEffort(error, dimLenFuncs);
            CairoException.rethrowCleanupFailure(error);
        }

        @Override
        public void cursorClosed() {
            Throwable error = Function.cursorClosed(null, nanRateFunc);
            error = Function.cursorClosed(error, maxDimLenFunc);
            error = Function.cursorClosed(error, dimLenFuncs);
            CairoException.rethrowCleanupFailure(error);
        }

        @Override
        public ArrayView getArray(Record rec) {
            rnd.nextDoubleArray(nDims, array, nanRate, dimLens, position);
            return array;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            this.rnd = executionContext.getRandom();
            if (nanRateFunc != null) {
                nanRateFunc.init(symbolTableSource, executionContext);
                this.nanRate = validateArgValue(nanRateFunc.getLong(null), nanRatePos, "nanRate");
            }
            if (maxDimLenFunc != null) {
                maxDimLenFunc.init(symbolTableSource, executionContext);
                validateArgValue(maxDimLenFunc.getLong(null), maxDimLenPos, "maxDimLength");
            }
            if (dimLenFuncs != null) {
                for (int i = 0, n = dimLenFuncs.size(); i < n; i++) {
                    final Function dimLenFunc = dimLenFuncs.getQuick(i);
                    if (dimLenFunc != null) {
                        dimLenFunc.init(symbolTableSource, executionContext);
                        dimLens.setQuick(i, validateArgValue(dimLenFunc.getLong(null), dimLenPositions.getQuick(i), "dimLength"));
                    }
                }
            }
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isRandom() {
            return true;
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof FixDimLenFunc other) {
                if (nanRateFunc != null && other.nanRateFunc != null) {
                    nanRateFunc.offerStateTo(other.nanRateFunc);
                }
                if (maxDimLenFunc != null && other.maxDimLenFunc != null) {
                    maxDimLenFunc.offerStateTo(other.maxDimLenFunc);
                }
                if (dimLenFuncs != null && other.dimLenFuncs != null) {
                    for (int i = 0, n = dimLenFuncs.size(); i < n; i++) {
                        final Function src = dimLenFuncs.getQuick(i);
                        final Function dst = other.dimLenFuncs.getQuick(i);
                        if (src != null && dst != null) {
                            src.offerStateTo(dst);
                        }
                    }
                }
            }
        }

        @Override
        public boolean shouldMemoize() {
            return true;
        }

        @Override
        public boolean supportsParallelism() {
            if (nanRateFunc != null && !nanRateFunc.supportsParallelism()) {
                return false;
            }
            if (maxDimLenFunc != null && !maxDimLenFunc.supportsParallelism()) {
                return false;
            }
            if (dimLenFuncs != null) {
                for (int i = 0, n = dimLenFuncs.size(); i < n; i++) {
                    final Function dimLenFunc = dimLenFuncs.getQuick(i);
                    if (dimLenFunc != null && !dimLenFunc.supportsParallelism()) {
                        return false;
                    }
                }
            }
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("rnd_double_array").val('(').val(array.getDimCount()).val(',');
            if (nanRateFunc != null) {
                sink.val(nanRateFunc);
            } else {
                sink.val(nanRate);
            }
            sink.val(",ignored,");
            for (int i = 0, n = dimLens.size(); i < n; i++) {
                if (i > 0) {
                    sink.val(',');
                }
                final Function dimLenFunc = dimLenFuncs != null ? dimLenFuncs.getQuick(i) : null;
                if (dimLenFunc != null) {
                    sink.val(dimLenFunc);
                } else {
                    sink.val(dimLens.getQuick(i));
                }
            }
            sink.val(')');
        }
    }

    private static class RndDimLenFunc extends ArrayFunction {
        private final @Nullable Function maxDimLenFunc;
        private final int maxDimLenPos;
        private final int nDims;
        private final @Nullable Function nanRateFunc;
        private final int nanRatePos;
        private final int position;
        private DirectArray array;
        private int maxDimLen;
        private int nanRate;
        private Rnd rnd;

        public RndDimLenFunc(
                CairoConfiguration configuration,
                int nDims,
                int nanRate,
                @Nullable Function nanRateFunc,
                int nanRatePos,
                int maxDimLen,
                @Nullable Function maxDimLenFunc,
                int maxDimLenPos,
                int position
        ) {
            try {
                this.array = new DirectArray(configuration);
                this.type = ColumnType.encodeArrayType(ColumnType.DOUBLE, nDims);
                this.array.setType(type);
            } catch (Throwable th) {
                this.array = Misc.free(array);
                throw th;
            }
            this.nanRate = nanRate;
            this.nanRateFunc = nanRateFunc;
            this.nanRatePos = nanRatePos;
            this.nDims = nDims;
            this.maxDimLen = maxDimLen;
            this.maxDimLenFunc = maxDimLenFunc;
            this.maxDimLenPos = maxDimLenPos;
            this.position = position;
        }

        @Override
        public void close() {
            this.array = Misc.free(array);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, nanRateFunc), maxDimLenFunc));
        }

        @Override
        public void cursorClosed() {
            CairoException.rethrowCleanupFailure(Function.cursorClosed(Function.cursorClosed(null, nanRateFunc), maxDimLenFunc));
        }

        @Override
        public ArrayView getArray(Record rec) {
            rnd.nextDoubleArray(nDims, array, nanRate, maxDimLen, position);
            return array;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            this.rnd = executionContext.getRandom();
            if (nanRateFunc != null) {
                nanRateFunc.init(symbolTableSource, executionContext);
                this.nanRate = validateArgValue(nanRateFunc.getLong(null), nanRatePos, "nanRate");
            }
            if (maxDimLenFunc != null) {
                maxDimLenFunc.init(symbolTableSource, executionContext);
                final int len = validateArgValue(maxDimLenFunc.getLong(null), maxDimLenPos, "maxDimLength");
                if (len == 0) {
                    throw SqlException.$(maxDimLenPos, "maxDimLength must be a positive integer [maxDimLength=").put(len).put(']');
                }
                this.maxDimLen = len;
            }
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isRandom() {
            return true;
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof RndDimLenFunc other) {
                if (nanRateFunc != null && other.nanRateFunc != null) {
                    nanRateFunc.offerStateTo(other.nanRateFunc);
                }
                if (maxDimLenFunc != null && other.maxDimLenFunc != null) {
                    maxDimLenFunc.offerStateTo(other.maxDimLenFunc);
                }
            }
        }

        @Override
        public boolean shouldMemoize() {
            return true;
        }

        @Override
        public boolean supportsParallelism() {
            return (nanRateFunc == null || nanRateFunc.supportsParallelism())
                    && (maxDimLenFunc == null || maxDimLenFunc.supportsParallelism());
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("rnd_double_array").val('(').val(array.getDimCount()).val(',');
            if (nanRateFunc != null) {
                sink.val(nanRateFunc);
            } else {
                sink.val(nanRate);
            }
            sink.val(',');
            if (maxDimLenFunc != null) {
                sink.val(maxDimLenFunc);
            } else {
                sink.val(maxDimLen);
            }
            sink.val(')');
        }
    }
}
