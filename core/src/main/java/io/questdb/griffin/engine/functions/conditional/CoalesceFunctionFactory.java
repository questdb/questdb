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

package io.questdb.griffin.engine.functions.conditional;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.FloatFunction;
import io.questdb.griffin.engine.functions.GeoByteFunction;
import io.questdb.griffin.engine.functions.GeoIntFunction;
import io.questdb.griffin.engine.functions.GeoLongFunction;
import io.questdb.griffin.engine.functions.GeoShortFunction;
import io.questdb.griffin.engine.functions.IPv4Function;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.IntervalFunction;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.decimal.Decimal128Function;
import io.questdb.griffin.engine.functions.decimal.Decimal16Function;
import io.questdb.griffin.engine.functions.decimal.Decimal256Function;
import io.questdb.griffin.engine.functions.decimal.Decimal32Function;
import io.questdb.griffin.engine.functions.decimal.Decimal64Function;
import io.questdb.griffin.engine.functions.decimal.Decimal8Function;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.*;

public class CoalesceFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int returnType = validateAndResolveCommonType(position, args, argPositions, bindContext);
        for (int i = 0, n = args.size(); i < n; i++) {
            CaseCommon.validateBoundCast(args.getQuick(i), argPositions.getQuick(i), returnType);
        }
        checkSupportedType(position, returnType);
        return switch (tagOf(returnType)) {
            case BOOLEAN, SHORT, BYTE, CHAR -> {
                final BoundExpression first = args.getQuick(0);
                if (isNull(first.getDataType())) {
                    final ConstantExpression nullConst = bindContext.nullConstant(returnType, position);
                    yield first instanceof ConstantExpression firstConst && firstConst.isInAllFolded()
                            ? nullConst.markInAllFolded()
                            : nullConst;
                }
                yield first;
            }
            default -> null;
        };
    }

    /**
     * NULL when every argument is, whatever type the call returns.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        for (int i = 0, n = argValues.size(); i < n; i++) {
            if (argValues.getQuick(i) != NullValue.NULL) {
                return NullValue.UNKNOWN;
            }
        }
        return NullValue.NULL;
    }

    @Override
    public int getResultType(IntList argTypes) {
        final long fold = checkValueTypes(foldValueTypes(argTypes), argTypes);
        if (CaseCommon.getFoldFailureIndex(fold) >= 0) {
            return ColumnType.UNDEFINED;
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);
        return switch (tagOf(returnType)) {
            case STRING, SYMBOL -> STRING;
            case BOOLEAN, SHORT, BYTE, CHAR -> isNull(argTypes.getQuick(0)) ? returnType : argTypes.getQuick(0);
            default -> returnType;
        };
    }

    @Override
    public String getSignature() {
        return "coalesce(V)";
    }

    @Override
    public boolean managesInAllFolded() {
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
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "coalesce can be used with 2 or more arguments");
        }

        final int argsSize = args.size();
        final IntList argTypes = ResultTypes.argTypes(args);
        final long fold = checkValueTypes(foldValueTypes(argTypes), argTypes);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);
        if (failureIndex >= 0) {
            throw CaseCommon.foldError(fold, args.getQuick(failureIndex).getType(), argPositions.getQuick(failureIndex), "coalesce cannot be used with bind variables");
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);

        // A cast can close the argument it replaces, so it replaces the argument in args: when this
        // method throws, the caller closes the casts, not the arguments they replaced.
        for (int i = 0; i < argsSize; i++) {
            args.setQuick(i, CaseCommon.getCastFunction(args.getQuick(i), argPositions.getQuick(i), returnType, configuration, sqlExecutionContext));
        }
        if (argsSize > 2) {
            // copy, args collection will be reused by sql parser
            args = new ObjList<>(args);
        }

        return switch (tagOf(returnType)) {
            case DOUBLE ->
                    argsSize == 2 ? new TwoDoubleCoalesceFunction(args) : new DoubleCoalesceFunction(args, argsSize);
            case DATE -> argsSize == 2 ? new TwoDateCoalesceFunction(args) : new DateCoalesceFunction(args, argsSize);
            case TIMESTAMP ->
                    argsSize == 2 ? new TwoTimestampCoalesceFunction(args, returnType) : new TimestampCoalesceFunction(args, returnType);
            case LONG -> argsSize == 2 ? new TwoLongCoalesceFunction(args) : new LongCoalesceFunction(args, argsSize);
            case LONG256 -> argsSize == 2 ? new TwoLong256CoalesceFunction(args) : new Long256CoalesceFunction(args);
            case INT -> argsSize == 2 ? new TwoIntCoalesceFunction(args) : new IntCoalesceFunction(args, argsSize);
            case IPv4 -> argsSize == 2 ? new TwoIPv4CoalesceFunction(args) : new IPv4CoalesceFunction(args, argsSize);
            case FLOAT ->
                    argsSize == 2 ? new TwoFloatCoalesceFunction(args) : new FloatCoalesceFunction(args, argsSize);
            case STRING, SYMBOL -> {
                if (argsSize == 2) {
                    final int type0 = tagOf(args.getQuick(0).getType());
                    if (type0 != tagOf(args.getQuick(1).getType())) {
                        yield new TwoSymStrCoalesceFunction(args);
                    } else if (type0 == SYMBOL) {
                        yield new TwoSymCoalesceFunction(args);
                    } else {
                        yield new TwoStrCoalesceFunction(args);
                    }
                }
                yield new SymStrCoalesceFunction(args, argsSize);
            }
            case VARCHAR ->
                    argsSize == 2 ? new TwoVarcharCoalesceFunction(args) : new VarcharCoalesceFunction(args, argsSize);
            case UUID -> argsSize == 2 ? new TwoUuidCoalesceFunction(args) : new UuidCoalesceFunction(args, argsSize);
            case GEOBYTE -> new GeoByteCoalesceFunction(returnType, ownArgs(args), argsSize);
            case GEOSHORT -> new GeoShortCoalesceFunction(returnType, ownArgs(args), argsSize);
            case GEOINT -> new GeoIntCoalesceFunction(returnType, ownArgs(args), argsSize);
            case GEOLONG -> new GeoLongCoalesceFunction(returnType, ownArgs(args), argsSize);
            case INTERVAL -> new IntervalCoalesceFunction(returnType, ownArgs(args), argsSize);
            case BOOLEAN, SHORT, BYTE, CHAR -> {
                // coalesce() supports no NULL for these types and returns the first argument; close
                // the others, which nothing reads
                for (int i = 1; i < argsSize; i++) {
                    args.setQuick(i, Misc.free(args.getQuick(i)));
                }
                yield args.getQuick(0);
            }
            case DECIMAL8 ->
                    argsSize == 2 ? new TwoDecimal8CoalesceFunction(returnType, args) : new Decimal8CoalesceFunction(returnType, args, argsSize);
            case DECIMAL16 ->
                    argsSize == 2 ? new TwoDecimal16CoalesceFunction(returnType, args) : new Decimal16CoalesceFunction(returnType, args, argsSize);
            case DECIMAL32 ->
                    argsSize == 2 ? new TwoDecimal32CoalesceFunction(returnType, args) : new Decimal32CoalesceFunction(returnType, args, argsSize);
            case DECIMAL64 ->
                    argsSize == 2 ? new TwoDecimal64CoalesceFunction(returnType, args) : new Decimal64CoalesceFunction(returnType, args, argsSize);
            case DECIMAL128 ->
                    argsSize == 2 ? new TwoDecimal128CoalesceFunction(returnType, args) : new Decimal128CoalesceFunction(returnType, args, argsSize);
            case DECIMAL256 ->
                    argsSize == 2 ? new TwoDecimal256CoalesceFunction(returnType, args) : new Decimal256CoalesceFunction(returnType, args, argsSize);
            default -> throw SqlException.$(position, "coalesce cannot be used with ")
                    .put(nameOf(returnType))
                    .put(" data type");
        };
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        throw SqlException.$(sqlPos, "coalesce cannot be used with bind variables");
    }

    @Override
    public int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) throws SqlException {
        throw SqlException.$(sqlPos, "coalesce cannot be used with bind variables");
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int returnType = validateAndResolveCommonType(position, args, argPositions, bindContext);
        checkSupportedType(position, returnType);
        final int arg0Type = args.getQuick(0).getDataType();
        return switch (tagOf(returnType)) {
            case STRING, SYMBOL -> STRING;
            case BOOLEAN, SHORT, BYTE, CHAR -> isNull(arg0Type) ? returnType : arg0Type;
            default -> returnType;
        };
    }

    private static void checkSupportedType(int position, int returnType) throws SqlException {
        switch (tagOf(returnType)) {
            case DOUBLE, DATE, TIMESTAMP, LONG, LONG256, INT, IPv4, FLOAT, STRING, SYMBOL, VARCHAR, UUID,
                 GEOBYTE, GEOSHORT, GEOINT, GEOLONG, INTERVAL, BOOLEAN, SHORT, BYTE, CHAR,
                 DECIMAL8, DECIMAL16, DECIMAL32, DECIMAL64, DECIMAL128, DECIMAL256 -> {
            }
            default -> throw SqlException.$(position, "coalesce cannot be used with ")
                    .put(nameOf(returnType))
                    .put(" data type");
        }
    }

    private static int validateAndResolveCommonType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "coalesce can be used with 2 or more arguments");
        }
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0, n = args.size(); i < n; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        final long fold = checkValueTypes(foldValueTypes(argTypes), argTypes);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);
        if (failureIndex >= 0) {
            throw CaseCommon.foldError(fold, argTypes.getQuick(failureIndex), argPositions.getQuick(failureIndex), "coalesce cannot be used with bind variables");
        }
        return CaseCommon.getFoldCommonType(fold);
    }

    /**
     * Checks the arguments in order, see {@link CaseCommon#checkValueType}.
     */
    private static long checkValueTypes(long fold, IntList argTypes) {
        for (int i = 0, n = argTypes.size(); i < n; i++) {
            fold = CaseCommon.checkValueType(fold, argTypes.getQuick(i), i);
        }
        return fold;
    }

    /**
     * Folds the arguments in order, see {@link CaseCommon#foldValueType}.
     */
    private static long foldValueTypes(IntList argTypes) {
        long fold = CaseCommon.EMPTY_FOLD;
        for (int i = 0, n = argTypes.size(); i < n; i++) {
            fold = CaseCommon.foldValueType(fold, argTypes.getQuick(i), i);
        }
        return fold;
    }

    private static boolean isNotNull(Long256 value) {
        return value != null &&
                value != Long256Impl.NULL_LONG256 && (value.getLong0() != Numbers.LONG_NULL ||
                value.getLong1() != Numbers.LONG_NULL ||
                value.getLong2() != Numbers.LONG_NULL ||
                value.getLong3() != Numbers.LONG_NULL);
    }

    /**
     * The arguments as a list the function may keep: the parser reuses a list of two.
     */
    private static ObjList<Function> ownArgs(ObjList<Function> args) {
        return args.size() > 2 ? args : new ObjList<>(args);
    }

    private interface BinaryCoalesceFunction extends BinaryFunction {
        @Override
        default int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        default String getName() {
            return "coalesce";
        }
    }

    private interface MultiArgCoalesceFunction extends MultiArgFunction {
        @Override
        default int getOwnComplexity() {
            return COMPLEXITY_NONE;
        }

        @Override
        default String getName() {
            return "coalesce";
        }
    }

    private static class DateCoalesceFunction extends DateFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public DateCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getDate(Record rec) {
            for (int i = 0; i < size; i++) {
                long value = args.getQuick(i).getDate(rec);
                if (value != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return Numbers.LONG_NULL;
        }
    }

    private static class Decimal128CoalesceFunction extends Decimal128Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal128CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            for (int i = 0; i < size; i++) {
                final Function arg = args.getQuick(i);
                arg.getDecimal128(rec, sink);
                if (!sink.isNull()) {
                    return;
                }
            }
            sink.ofRawNull();
        }
    }

    private static class Decimal16CoalesceFunction extends Decimal16Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal16CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public short getDecimal16(Record rec) {
            for (int i = 0; i < size; i++) {
                short value = args.getQuick(i).getDecimal16(rec);
                if (value != Decimals.DECIMAL16_NULL) {
                    return value;
                }
            }
            return Decimals.DECIMAL16_NULL;
        }
    }

    private static class Decimal256CoalesceFunction extends Decimal256Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal256CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            for (int i = 0; i < size; i++) {
                final Function arg = args.getQuick(i);
                arg.getDecimal256(rec, sink);
                if (!sink.isNull()) {
                    return;
                }
            }
            sink.ofRawNull();
        }
    }

    private static class Decimal32CoalesceFunction extends Decimal32Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal32CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public int getDecimal32(Record rec) {
            for (int i = 0; i < size; i++) {
                int value = args.getQuick(i).getDecimal32(rec);
                if (value != Decimals.DECIMAL32_NULL) {
                    return value;
                }
            }
            return Decimals.DECIMAL32_NULL;
        }
    }

    private static class Decimal64CoalesceFunction extends Decimal64Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal64CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getDecimal64(Record rec) {
            for (int i = 0; i < size; i++) {
                long value = args.getQuick(i).getDecimal64(rec);
                if (value != Decimals.DECIMAL64_NULL) {
                    return value;
                }
            }
            return Decimals.DECIMAL64_NULL;
        }
    }

    private static class Decimal8CoalesceFunction extends Decimal8Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Decimal8CoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public byte getDecimal8(Record rec) {
            for (int i = 0; i < size; i++) {
                byte value = args.getQuick(i).getDecimal8(rec);
                if (value != Decimals.DECIMAL8_NULL) {
                    return value;
                }
            }
            return Decimals.DECIMAL8_NULL;
        }
    }

    private static class DoubleCoalesceFunction extends DoubleFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public DoubleCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public double getDouble(Record rec) {
            for (int i = 0; i < size; i++) {
                double value = args.getQuick(i).getDouble(rec);
                if (Numbers.isFinite(value)) {
                    return value;
                }
            }
            return Double.NaN;
        }
    }

    private static class FloatCoalesceFunction extends FloatFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public FloatCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public float getFloat(Record rec) {
            for (int i = 0; i < size; i++) {
                float value = args.getQuick(i).getFloat(rec);
                if (Numbers.isFinite(value)) {
                    return value;
                }
            }
            return Float.NaN;
        }
    }

    private static class GeoByteCoalesceFunction extends GeoByteFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public GeoByteCoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public byte getGeoByte(Record rec) {
            for (int i = 0; i < size; i++) {
                final byte value = args.getQuick(i).getGeoByte(rec);
                if (value != GeoHashes.BYTE_NULL) {
                    return value;
                }
            }
            return GeoHashes.BYTE_NULL;
        }
    }

    private static class GeoIntCoalesceFunction extends GeoIntFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public GeoIntCoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public int getGeoInt(Record rec) {
            for (int i = 0; i < size; i++) {
                final int value = args.getQuick(i).getGeoInt(rec);
                if (value != GeoHashes.INT_NULL) {
                    return value;
                }
            }
            return GeoHashes.INT_NULL;
        }
    }

    private static class GeoLongCoalesceFunction extends GeoLongFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public GeoLongCoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getGeoLong(Record rec) {
            for (int i = 0; i < size; i++) {
                final long value = args.getQuick(i).getGeoLong(rec);
                if (value != GeoHashes.NULL) {
                    return value;
                }
            }
            return GeoHashes.NULL;
        }
    }

    private static class GeoShortCoalesceFunction extends GeoShortFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public GeoShortCoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public short getGeoShort(Record rec) {
            for (int i = 0; i < size; i++) {
                final short value = args.getQuick(i).getGeoShort(rec);
                if (value != GeoHashes.SHORT_NULL) {
                    return value;
                }
            }
            return GeoHashes.SHORT_NULL;
        }
    }

    private static class IPv4CoalesceFunction extends IPv4Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public IPv4CoalesceFunction(ObjList<Function> args, int size) {
            super();
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public int getIPv4(Record rec) {
            for (int i = 0; i < size; i++) {
                int value = args.getQuick(i).getIPv4(rec);
                if (value != Numbers.IPv4_NULL) {
                    return value;
                }
            }
            return Numbers.IPv4_NULL;
        }
    }

    private static class IntCoalesceFunction extends IntFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public IntCoalesceFunction(ObjList<Function> args, int size) {
            super();
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public int getInt(Record rec) {
            for (int i = 0; i < size; i++) {
                int value = args.getQuick(i).getInt(rec);
                if (value != Numbers.INT_NULL) {
                    return value;
                }
            }
            return Numbers.INT_NULL;
        }
    }

    private static class IntervalCoalesceFunction extends IntervalFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public IntervalCoalesceFunction(int type, ObjList<Function> args, int size) {
            super(type);
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public @NotNull Interval getInterval(Record rec) {
            for (int i = 0; i < size; i++) {
                final Interval value = args.getQuick(i).getInterval(rec);
                if (value.getLo() != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return Interval.NULL;
        }
    }

    private static class Long256CoalesceFunction extends Long256Function implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public Long256CoalesceFunction(ObjList<Function> args) {
            this.args = args;
            this.size = args.size();
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            for (int i = 0; i < size; i++) {
                Long256 value = args.getQuick(i).getLong256A(rec);
                if (isNotNull(value)) {
                    Numbers.appendLong256(value, sink);
                    return;
                }
            }
        }

        @Override
        public Long256 getLong256A(Record rec) {
            Long256 value = Long256Impl.NULL_LONG256;
            for (int i = 0; i < size; i++) {
                value = args.getQuick(i).getLong256A(rec);
                if (isNotNull(value)) {
                    return value;
                }
            }
            return value;
        }

        @Override
        public Long256 getLong256B(Record rec) {
            Long256 value = Long256Impl.NULL_LONG256;
            for (int i = 0; i < size; i++) {
                value = args.getQuick(i).getLong256B(rec);
                if (isNotNull(value)) {
                    return value;
                }
            }
            return value;
        }
    }

    public static class LongCoalesceFunction extends LongFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public LongCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getLong(Record rec) {
            long value;
            for (int i = 0; i < size; i++) {
                value = args.getQuick(i).getLong(rec);
                if (value != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return Numbers.LONG_NULL;
        }
    }

    private static class SymStrCoalesceFunction extends StrFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public SymStrCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }


        @Override
        public CharSequence getStrA(Record rec) {
            for (int i = 0; i < size; i++) {
                Function arg = args.getQuick(i);
                CharSequence value = (isSymbol(arg.getType())) ? arg.getSymbol(rec) : arg.getStrA(rec);
                if (value != null) {
                    return value;
                }
            }
            return null;
        }

        @Override
        public CharSequence getStrB(Record rec) {
            for (int i = 0; i < size; i++) {
                Function arg = args.getQuick(i);
                CharSequence value = (isSymbol(arg.getType())) ? arg.getSymbolB(rec) : arg.getStrB(rec);
                if (value != null) {
                    return value;
                }
            }
            return null;
        }
    }

    private static class TimestampCoalesceFunction extends TimestampFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public TimestampCoalesceFunction(ObjList<Function> args, int columnType) {
            super(columnType);
            this.args = args;
            this.size = args.size();
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getTimestamp(Record rec) {
            for (int i = 0; i < size; i++) {
                Function arg = args.getQuick(i);
                long value = arg.getTimestamp(rec);
                if (value != Numbers.LONG_NULL) {
                    return timestampDriver.from(value, ColumnType.getTimestampType(arg.getType()));
                }
            }
            return Numbers.LONG_NULL;
        }
    }

    private static class TwoDateCoalesceFunction extends DateFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDateCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public long getDate(Record rec) {
            long value = args0.getDate(rec);
            if (value != Numbers.LONG_NULL) {
                return value;
            }
            return args1.getDate(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal128CoalesceFunction extends Decimal128Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal128CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            args0.getDecimal128(rec, sink);
            if (!sink.isNull()) {
                return;
            }
            args1.getDecimal128(rec, sink);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal16CoalesceFunction extends Decimal16Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal16CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public short getDecimal16(Record rec) {
            short value = args0.getDecimal16(rec);
            if (value != Decimals.DECIMAL16_NULL) {
                return value;
            }
            return args1.getDecimal16(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal256CoalesceFunction extends Decimal256Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal256CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            args0.getDecimal256(rec, sink);
            if (!sink.isNull()) {
                return;
            }
            args1.getDecimal256(rec, sink);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal32CoalesceFunction extends Decimal32Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal32CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public int getDecimal32(Record rec) {
            int value = args0.getDecimal32(rec);
            if (value != Decimals.DECIMAL32_NULL) {
                return value;
            }
            return args1.getDecimal32(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal64CoalesceFunction extends Decimal64Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal64CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public long getDecimal64(Record rec) {
            long value = args0.getDecimal64(rec);
            if (value != Decimals.DECIMAL64_NULL) {
                return value;
            }
            return args1.getDecimal64(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDecimal8CoalesceFunction extends Decimal8Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDecimal8CoalesceFunction(int type, ObjList<Function> args) {
            super(type);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public byte getDecimal8(Record rec) {
            byte value = args0.getDecimal8(rec);
            if (value != Decimals.DECIMAL8_NULL) {
                return value;
            }
            return args1.getDecimal8(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoDoubleCoalesceFunction extends DoubleFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoDoubleCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public double getDouble(Record rec) {
            double value = args0.getDouble(rec);
            if (Numbers.isFinite(value)) {
                return value;
            }
            return args1.getDouble(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoFloatCoalesceFunction extends FloatFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoFloatCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public float getFloat(Record rec) {
            float value = args0.getFloat(rec);
            if (Numbers.isFinite(value)) {
                return value;
            }
            return args1.getFloat(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoIPv4CoalesceFunction extends IPv4Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoIPv4CoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public int getIPv4(Record rec) {
            int value = args0.getIPv4(rec);
            if (value != Numbers.IPv4_NULL) {
                return value;
            }
            return args1.getIPv4(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoIntCoalesceFunction extends IntFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoIntCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public int getInt(Record rec) {
            int value = args0.getInt(rec);
            if (value != Numbers.INT_NULL) {
                return value;
            }
            return args1.getInt(rec);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoLong256CoalesceFunction extends Long256Function implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoLong256CoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            Long256 value = args0.getLong256A(rec);
            if (!isNotNull(value)) {
                value = args1.getLong256A(rec);
            }
            Numbers.appendLong256(value, sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            Long256 value = args0.getLong256A(rec);
            if (isNotNull(value)) {
                return value;
            }
            return args1.getLong256A(rec);
        }

        @Override
        public Long256 getLong256B(Record rec) {
            Long256 value = args0.getLong256B(rec);
            if (isNotNull(value)) {
                return value;
            }
            return args1.getLong256B(rec);
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    public static class TwoLongCoalesceFunction extends LongFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoLongCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public long getLong(Record rec) {
            long value = args0.getLong(rec);
            if (value != Numbers.LONG_NULL) {
                return value;
            }
            return args1.getLong(rec);
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoStrCoalesceFunction extends StrFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoStrCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            CharSequence value = args0.getStrA(rec);
            if (value != null) {
                return value;
            }
            return args1.getStrA(rec);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            CharSequence value = args0.getStrB(rec);
            if (value != null) {
                return value;
            }
            return args1.getStrB(rec);
        }
    }

    private static class TwoSymCoalesceFunction extends StrFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoSymCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            CharSequence value = args0.getSymbol(rec);
            if (value != null) {
                return value;
            }
            return args1.getSymbol(rec);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            CharSequence value = args0.getSymbolB(rec);
            if (value != null) {
                return value;
            }
            return args1.getSymbolB(rec);
        }
    }

    private static class TwoSymStrCoalesceFunction extends StrFunction implements BinaryCoalesceFunction {
        private final boolean arg1IsSymbol;
        private final Function args0;
        private final boolean args0IsSymbol;
        private final Function args1;

        public TwoSymStrCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
            this.args0IsSymbol = isSymbol(args0.getType());
            this.arg1IsSymbol = isSymbol(args1.getType());
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            CharSequence value = args0IsSymbol ? args0.getSymbol(rec) : args0.getStrA(rec);
            if (value != null) {
                return value;
            }
            return arg1IsSymbol ? args1.getSymbol(rec) : args1.getStrA(rec);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            CharSequence value = args0IsSymbol ? args0.getSymbolB(rec) : args0.getStrB(rec);
            if (value != null) {
                return value;
            }
            return arg1IsSymbol ? args1.getSymbolB(rec) : args1.getStrB(rec);
        }
    }

    private static class TwoTimestampCoalesceFunction extends TimestampFunction implements BinaryCoalesceFunction {
        private final int arg0Type;
        private final int arg1Type;
        private final Function args0;
        private final Function args1;

        public TwoTimestampCoalesceFunction(ObjList<Function> args, int columnType) {
            super(columnType);
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
            this.arg0Type = ColumnType.getTimestampType(args0.getType());
            this.arg1Type = ColumnType.getTimestampType(args1.getType());
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }

        @Override
        public long getTimestamp(Record rec) {
            long value = args0.getTimestamp(rec);
            if (value != Numbers.LONG_NULL) {
                return timestampDriver.from(value, arg0Type);
            }
            return timestampDriver.from(args1.getTimestamp(rec), arg1Type);
        }
    }

    private static class TwoUuidCoalesceFunction extends UuidFunction implements BinaryFunction {
        private final Function args0;
        private final Function args1;

        public TwoUuidCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public long getLong128Hi(Record rec) {
            long hi0 = args0.getLong128Hi(rec);
            if (hi0 != Numbers.LONG_NULL) {
                return hi0; // if hi is not NaN then we know Long128 is not null
            }
            long lo0 = args0.getLong128Lo(rec);
            if (lo0 != Numbers.LONG_NULL) {
                return hi0; // if lo is not NaN then we know Long128 is not null, and we can return hi0 even if it is NaN
            }
            // ok, both hi and lo are NaN, we use the value from the second argument
            return args1.getLong128Hi(rec);
        }

        @Override
        public long getLong128Lo(Record rec) {
            long lo0 = args0.getLong128Lo(rec);
            if (lo0 != Numbers.LONG_NULL) {
                return lo0; // lo is not NaN -> Long128 is not null, that's easy
            }
            long hi0 = args0.getLong128Hi(rec);
            if (hi0 != Numbers.LONG_NULL) {
                return lo0; // hi is not NaN  -> Long128 is not null -> we can return lo even if it is NaN
            }
            // ok, both hi and lo are NaN, we use the value from the second argument
            return args1.getLong128Lo(rec);
        }

        @Override
        public Function getRight() {
            return args1;
        }
    }

    private static class TwoVarcharCoalesceFunction extends VarcharFunction implements BinaryCoalesceFunction {
        private final Function args0;
        private final Function args1;

        public TwoVarcharCoalesceFunction(ObjList<Function> args) {
            assert args.size() == 2;
            this.args0 = args.getQuick(0);
            this.args1 = args.getQuick(1);
        }

        @Override
        public Function getLeft() {
            return args0;
        }

        @Override
        public Function getRight() {
            return args1;
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            Utf8Sequence value = args0.getVarcharA(rec);
            if (value != null) {
                return value;
            }
            return args1.getVarcharA(rec);
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            Utf8Sequence value = args0.getVarcharB(rec);
            if (value != null) {
                return value;
            }
            return args1.getVarcharB(rec);
        }
    }

    private static class UuidCoalesceFunction extends UuidFunction implements MultiArgFunction {
        private final ObjList<Function> args;
        private final int size;

        public UuidCoalesceFunction(ObjList<Function> args, int argsSize) {
            this.args = args;
            this.size = argsSize;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public long getLong128Hi(Record rec) {
            long value = Numbers.LONG_NULL;
            for (int i = 0; i < size; i++) {
                value = args.getQuick(i).getLong128Hi(rec);
                if (value != Numbers.LONG_NULL) {
                    return value;
                }
                long lo = args.getQuick(i).getLong128Lo(rec);
                if (lo != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return value;
        }

        @Override
        public long getLong128Lo(Record rec) {
            long value = Numbers.LONG_NULL;
            for (int i = 0; i < size; i++) {
                value = args.getQuick(i).getLong128Lo(rec);
                if (value != Numbers.LONG_NULL) {
                    return value;
                }
                long hi = args.getQuick(i).getLong128Hi(rec);
                if (hi != Numbers.LONG_NULL) {
                    return value;
                }
            }
            return value;
        }
    }

    private static class VarcharCoalesceFunction extends VarcharFunction implements MultiArgCoalesceFunction {
        private final ObjList<Function> args;
        private final int size;

        public VarcharCoalesceFunction(ObjList<Function> args, int size) {
            this.args = args;
            this.size = size;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            for (int i = 0; i < size; i++) {
                Function arg = args.getQuick(i);
                Utf8Sequence value = arg.getVarcharA(rec);
                if (value != null) {
                    return value;
                }
            }
            return null;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            for (int i = 0; i < size; i++) {
                Function arg = args.getQuick(i);
                Utf8Sequence value = arg.getVarcharB(rec);
                if (value != null) {
                    return value;
                }
            }
            return null;
        }
    }
}
