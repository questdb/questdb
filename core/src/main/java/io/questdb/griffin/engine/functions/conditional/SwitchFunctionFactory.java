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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.eq.EqBinaryFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqDoubleArrayFunctionFactory;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256FromCharSequenceDecoder;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import org.jetbrains.annotations.NotNull;

public class SwitchFunctionFactory implements FunctionFactory {
    private static final IntMethod GET_BYTE = SwitchFunctionFactory::getByte;
    private static final IntMethod GET_CHAR = SwitchFunctionFactory::getChar;
    private static final LongMethod GET_DATE = SwitchFunctionFactory::getDate;
    private static final IntMethod GET_INT = SwitchFunctionFactory::getInt;
    private static final LongMethod GET_LONG = SwitchFunctionFactory::getLong;
    private static final IntMethod GET_SHORT = SwitchFunctionFactory::getShort;

    @Override
    public String getSignature() {
        return "switch(V)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "switch requires at least 2 arguments");
        }
        int n = args.size();
        final Function keyFunction = args.getQuick(0);
        final boolean isNullOperand = ColumnType.isNull(keyFunction.getType());
        if (ArrayConstant.isUntypedEmpty(keyFunction)) {
            assignDoubleArrayType(keyFunction, sqlExecutionContext);
        }

        Function elseBranch;
        final int elseBranchPosition;
        int returnType = -1;
        if (n % 2 == 0) {
            elseBranch = args.getLast();
            elseBranchPosition = argPositions.getLast();
            returnType = elseBranch.getType();
            n--;
        } else {
            elseBranch = null;
            elseBranchPosition = -1;
        }

        // a NULL operand, as in 'CASE null WHEN 1', has no type: its keys take the type of the
        // first non-NULL one
        final int keyType = keyTypeOf(args, n);
        final boolean isEqualityKeyed = isEqualityKeyed(keyType);
        // '=' compares a FLOAT at DOUBLE width, so a FLOAT operand's keys are read as DOUBLE
        final int keyCastType = ColumnType.tagOf(keyType) == ColumnType.FLOAT ? ColumnType.DOUBLE : keyType;
        int nullKeyIndex = -1;
        for (int i = 1; i < n; i += 2) {
            final Function keyFunc = args.getQuick(i);
            final int keyArgType = keyFunc.getType();
            if (!keyFunc.isConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant expected");
            }
            if (isEqualityKeyed ? !isEqualityKey(keyFunc, keyType) : !ColumnType.isConvertibleFrom(keyArgType, keyType)) {
                throw SqlException.position(argPositions.getQuick(i))
                        .put("type mismatch [expected=").put(ColumnType.nameOf(keyType))
                        .put(", actual=").put(ColumnType.nameOf(keyArgType))
                        .put(']');
            }
            if (isNullOperand && nullKeyIndex < 0 && (isEqualityKeyed
                    ? isNullKey(keyFunc, argPositions.getQuick(i), keyType, sqlExecutionContext)
                    : keyFunc.isNullConstant())) {
                nullKeyIndex = i;
            }
            // getEqualityKeyedFunction() converts such a key as '=' does: a cast would reject a key
            // that the operand's type cannot hold, which '=' finds unequal to every value
            if (!isEqualityKeyed) {
                args.setQuick(
                        i,
                        CaseCommon.getCastFunction(
                                args.getQuick(i),
                                argPositions.getQuick(i),
                                keyCastType,
                                configuration,
                                sqlExecutionContext
                        )
                );
            }

            // determine common return type
            returnType = CaseCommon.getCommonType(returnType, args.getQuick(i + 1).getType(), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
        }

        // another loop to create cast functions and replace current value function
        // start with 2 to avoid offsetting each function position
        for (int i = 2; i < n; i += 2) {
            args.setQuick(
                    i,
                    CaseCommon.getCastToCommonTypeFunction(
                            args.getQuick(i),
                            argPositions.getQuick(i),
                            returnType,
                            configuration,
                            sqlExecutionContext
                    )
            );
        }

        // don't forget to cast the else branch function
        if (elseBranch != null) {
            elseBranch = CaseCommon.getCastToCommonTypeFunction(
                    elseBranch,
                    elseBranchPosition,
                    returnType,
                    configuration,
                    sqlExecutionContext
            );
            args.setQuick(n, elseBranch);
        }

        final Function caseFunction;
        if (isNullOperand && n > 1) {
            // A NULL operand matches only a NULL key, as 'null = null' does, so the branch is
            // known now. Reading the operand as the key type would match a key that shares the
            // NULL's bits, such as IPv4 128.0.0.0, false or 0.
            final Function elseB = getElseFunction(returnType, elseBranch);
            final Function branch = nullKeyIndex > 0 ? args.getQuick(nullKeyIndex + 1) : elseB;
            final ObjList<Function> argsToPoke = new ObjList<>();
            for (int i = 2; i < n; i += 2) {
                argsToPoke.add(args.getQuick(i));
            }
            argsToPoke.add(elseB);
            argsToPoke.add(keyFunction);
            caseFunction = getKeyedCaseFunction(position, returnType, keyFunction, record -> branch, argsToPoke);
        } else if (isEqualityKeyed) {
            caseFunction = getEqualityKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, sqlExecutionContext);
        } else {
            caseFunction = switch (ColumnType.tagOf(keyType)) {
                case ColumnType.CHAR ->
                        getIntKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_CHAR);
                case ColumnType.INT, ColumnType.IPv4 ->
                        getIntKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_INT);
                case ColumnType.BYTE ->
                        getIntKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_BYTE);
                case ColumnType.SHORT ->
                        getIntKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_SHORT);
                case ColumnType.LONG ->
                        getLongKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_LONG);
                case ColumnType.FLOAT, ColumnType.DOUBLE ->
                        getDoubleKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch);
                case ColumnType.DATE ->
                        getLongKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, GET_DATE);
                case ColumnType.TIMESTAMP ->
                        getTimestampKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, keyType);
                case ColumnType.BOOLEAN ->
                        getIfElseFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch);
                case ColumnType.STRING,
                     ColumnType.VARCHAR -> // varchar is treated as char sequence, this works, but it's suboptimal
                        getCharSequenceKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch);
                case ColumnType.SYMBOL -> {
                    if (keyFunction instanceof SymbolFunction symFunc && symFunc.isSymbolTableStatic()) {
                        yield getSymbolKeyedFunction(args, argPositions, position, n, symFunc, returnType, elseBranch);
                    }
                    yield getCharSequenceKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch);
                }
                default -> throw SqlException.
                        $(argPositions.getQuick(0), "type ")
                        .put(ColumnType.nameOf(keyType))
                        .put(" is not supported in 'switch' type of 'case' statement");
            };
        }
        // The keys left in args only picked the branch, and the CASE does not hold them. Free them
        // once it exists: on an earlier error the caller frees them with the rest of args.
        for (int i = 1; i < n; i += 2) {
            args.setQuick(i, Misc.free(args.getQuick(i)));
        }
        return caseFunction;
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        if (argPos == 0) {
            throw SqlException.$(sqlPos, "bind variable is not supported here, please use column instead");
        } else {
            throw SqlException.$(sqlPos, "CASE values cannot be bind variables");
        }
    }

    private static void assignDoubleArrayType(Function array, SqlExecutionContext sqlExecutionContext) throws SqlException {
        array.assignType(doubleArrayTypeOf(array), sqlExecutionContext.getBindVariableService());
    }

    // '=' types the ARRAY[] literal as a DOUBLE array of its own dimensionality
    private static int doubleArrayTypeOf(Function array) {
        return ColumnType.encodeArrayType(ColumnType.DOUBLE, ColumnType.decodeArrayDimensionality(array.getType()));
    }

    private static byte getByte(Function function, Record record) {
        return function.getByte(record);
    }

    private static char getChar(Function function, Record record) {
        return function.getChar(record);
    }

    private static long getDate(Function function, Record record) {
        return function.getDate(record);
    }

    private static double getDouble(Function function, Record record) {
        return function.getDouble(record);
    }

    private static int getInt(Function function, Record record) {
        return function.getInt(record);
    }

    private static long getLong(Function function, Record record) {
        return function.getLong(record);
    }

    private static short getShort(Function function, Record record) {
        return function.getShort(record);
    }

    private static CharSequence getString(Function function, Record record) {
        return function.getStrA(record);
    }

    private static Function getKeyedCaseFunction(
            int position,
            int valueType,
            Function operand,
            CaseFunctionPicker picker,
            ObjList<Function> inputs
    ) throws SqlException {
        if (!operand.isConstant() || ColumnType.isNull(valueType)) {
            return CaseCommon.getCaseFunction(position, valueType, picker, inputs);
        }

        // All keys are constant. Use the same lookup as a row would, after checking every
        // key for duplicates. Keep the CASE wrapper for widening (e.g. INT to DOUBLE).
        final Function branch = picker.pick(null);
        final Function result = CaseCommon.getCaseFunction(position, valueType, r -> branch, inputs);
        // Only release the other inputs once construction succeeds. On failure the caller
        // still owns them. The CASE keeps this list for init(), isConstant() and close().
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final Function input = inputs.getQuick(i);
            if (input != branch) {
                Misc.free(input);
            }
            inputs.setQuick(i, null);
        }
        inputs.setPos(1);
        inputs.setQuick(0, branch);
        return result;
    }

    // the keys that '=' compares with a value of the operand's type as a value of that type
    private static boolean isEqualityKey(Function key, int operandType) {
        final int keyType = key.getType();
        if (ColumnType.isNull(keyType)) {
            return true;
        }
        return switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID, ColumnType.LONG256 -> keyType == operandType || isStringKey(keyType);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    ColumnType.isGeoHash(keyType) || isStringKey(keyType);
            case ColumnType.INTERVAL -> ColumnType.tagOf(keyType) == ColumnType.INTERVAL;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> DecimalUtil.getImplicitCastType(keyType) != 0;
            // '=' compares a DOUBLE array with a DOUBLE array, or with the ARRAY[] literal it types as one
            case ColumnType.ARRAY -> ColumnType.isArray(keyType)
                    && (ColumnType.decodeArrayElementType(keyType) == ColumnType.DOUBLE || ArrayConstant.isUntypedEmpty(key));
            default -> keyType == operandType;
        };
    }

    // the operand types that switch() matches as '=' does, by converting each key the way '=' does
    private static boolean isEqualityKeyed(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UUID, ColumnType.LONG128, ColumnType.LONG256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.INTERVAL,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.BINARY -> true;
            // '=' compares DOUBLE arrays only
            case ColumnType.ARRAY -> ColumnType.decodeArrayElementType(type) == ColumnType.DOUBLE;
            default -> false;
        };
    }

    /**
     * Returns true when '=' finds the key equal to the NULL of the operand's type: the key is NULL,
     * or converts to NULL as NULL::char does for a UUID and '' for a GEOHASH.
     */
    private static boolean isNullKey(
            Function key,
            int keyPosition,
            int operandType,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function operandKey = toOperandKey(key, keyPosition, operandType, sqlExecutionContext);
        final boolean isNull = operandKey != null && operandKey.isNullConstant();
        if (operandKey != key) {
            Misc.free(operandKey);
        }
        return isNull;
    }

    // the key types that '=' reads as text for a UUID, LONG256 or GEOHASH
    private static boolean isStringKey(int keyType) {
        return switch (ColumnType.tagOf(keyType)) {
            case ColumnType.CHAR, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> true;
            default -> false;
        };
    }

    // the type the keys are read as: the operand's, or for a NULL operand the first non-NULL key's
    private static int keyTypeOf(ObjList<Function> args, int n) {
        int type = args.getQuick(0).getType();
        for (int i = 1; i < n && ColumnType.isNull(type); i += 2) {
            final Function key = args.getQuick(i);
            type = ArrayConstant.isUntypedEmpty(key) ? doubleArrayTypeOf(key) : key.getType();
        }
        return type;
    }

    /**
     * Loads a key of a DECIMAL operand at the operand's scale, where equal decimals have equal bits.
     *
     * @return false when no value of the operand's type equals the key: it has more fractional
     * digits than the operand's scale, or more digits than the operand's precision
     */
    private static boolean loadDecimalKey(Function key, int operandType, Decimal256 sink, Decimal128 decimal128) {
        DecimalUtil.load(sink, decimal128, key, null);
        try {
            sink.rescale(ColumnType.getDecimalScale(operandType));
        } catch (NumericException e) {
            return false;
        }
        return sink.comparePrecision(ColumnType.getDecimalPrecision(operandType));
    }

    private static KeyFinder newKeyFinder(int operandType) {
        return switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID, ColumnType.LONG128 ->
                    new WideKeyFinder((f, r, keys) -> keys.apply(f.getLong128Lo(r), f.getLong128Hi(r), 0, 0), true);
            case ColumnType.LONG256 -> new WideKeyFinder((f, r, keys) -> {
                final Long256 value = f.getLong256A(r);
                return keys.apply(value.getLong0(), value.getLong1(), value.getLong2(), value.getLong3());
            }, true);
            case ColumnType.GEOBYTE -> new WideKeyFinder((f, r, keys) -> keys.apply(f.getGeoByte(r), 0, 0, 0), true);
            case ColumnType.GEOSHORT -> new WideKeyFinder((f, r, keys) -> keys.apply(f.getGeoShort(r), 0, 0, 0), true);
            case ColumnType.GEOINT -> new WideKeyFinder((f, r, keys) -> keys.apply(f.getGeoInt(r), 0, 0, 0), true);
            case ColumnType.GEOLONG -> new WideKeyFinder((f, r, keys) -> keys.apply(f.getGeoLong(r), 0, 0, 0), true);
            case ColumnType.INTERVAL -> new WideKeyFinder((f, r, keys) -> {
                final Interval value = f.getInterval(r);
                return keys.apply(value.getLo(), value.getHi(), 0, 0);
            }, true);
            case ColumnType.DECIMAL8 -> new WideKeyFinder((f, r, keys) -> keys.apply(f.getDecimal8(r), 0, 0, 0), true);
            case ColumnType.DECIMAL16 ->
                    new WideKeyFinder((f, r, keys) -> keys.apply(f.getDecimal16(r), 0, 0, 0), true);
            case ColumnType.DECIMAL32 ->
                    new WideKeyFinder((f, r, keys) -> keys.apply(f.getDecimal32(r), 0, 0, 0), true);
            case ColumnType.DECIMAL64 ->
                    new WideKeyFinder((f, r, keys) -> keys.apply(f.getDecimal64(r), 0, 0, 0), true);
            case ColumnType.DECIMAL128 -> {
                final Decimal128 value = new Decimal128();
                yield new WideKeyFinder((f, r, keys) -> {
                    f.getDecimal128(r, value);
                    return keys.apply(value.getHigh(), value.getLow(), 0, 0);
                }, false);
            }
            case ColumnType.DECIMAL256 -> {
                final Decimal256 value = new Decimal256();
                yield new WideKeyFinder((f, r, keys) -> {
                    f.getDecimal256(r, value);
                    return keys.apply(value.getHh(), value.getHl(), value.getLh(), value.getLl());
                }, false);
            }
            // equal arrays need not have equal bits: '=' compares their DOUBLE elements with a tolerance
            case ColumnType.ARRAY -> new LinearKeyFinder<>(Function::getArray, ArrayView::arrayEquals);
            case ColumnType.BINARY -> new LinearKeyFinder<>(Function::getBin, EqBinaryFunctionFactory::isEqual);
            default -> throw new AssertionError("not an equality-keyed type: " + ColumnType.nameOf(operandType));
        };
    }

    /**
     * Converts a key to the operand's type as '=' does to compare the two.
     *
     * @return the key, when it is NULL, has the operand's type or is an array that '=' compares
     * with the operand; else a constant of the operand's type; or null when '=' finds the key
     * unequal to every value of the operand's type
     */
    private static Function toOperandKey(
            Function key,
            int keyPosition,
            int operandType,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int keyType = key.getType();
        if (keyType == operandType || ColumnType.isNull(keyType)) {
            return key;
        }
        switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID: {
                final CharSequence value = key.getStrA(null);
                if (value == null) {
                    return Constants.getNullConstant(operandType);
                }
                try {
                    Uuid.checkDashesAndLength(value);
                    return new UuidConstant(Uuid.parseLo(value), Uuid.parseHi(value));
                } catch (NumericException e) {
                    return null;
                }
            }
            case ColumnType.LONG256: {
                final CharSequence value = key.getStrA(null);
                if (value == null) {
                    return Constants.getNullConstant(operandType);
                }
                final Long256Impl long256 = new Long256Impl();
                // '=' reads the digits after the '0x' prefix
                Long256FromCharSequenceDecoder.decode(value, 2, value.length(), long256::setAll);
                return new Long256Constant(long256);
            }
            case ColumnType.GEOBYTE:
            case ColumnType.GEOSHORT:
            case ColumnType.GEOINT:
            case ColumnType.GEOLONG:
                if (ColumnType.isGeoHash(keyType)) {
                    // a geohash of another precision equals no value, unless both are NULL
                    return GeoHashes.getGeoLong(keyType, key, null) == GeoHashes.NULL ? Constants.getNullConstant(operandType) : null;
                }
                return CastStrToGeoHashFunctionFactory.newInstance(keyPosition, operandType, key);
            case ColumnType.DECIMAL8:
            case ColumnType.DECIMAL16:
            case ColumnType.DECIMAL32:
            case ColumnType.DECIMAL64:
            case ColumnType.DECIMAL128:
            case ColumnType.DECIMAL256: {
                final Decimal256 decimal = sqlExecutionContext.getDecimal256();
                if (!loadDecimalKey(key, operandType, decimal, sqlExecutionContext.getDecimal128())) {
                    return null;
                }
                final int precision = ColumnType.getDecimalPrecision(operandType);
                final int scale = ColumnType.getDecimalScale(operandType);
                return decimal.isNull()
                        ? DecimalUtil.createNullDecimalConstant(precision, scale)
                        : DecimalUtil.createDecimalConstant(decimal, precision, scale);
            }
            case ColumnType.ARRAY:
                if (ArrayConstant.isUntypedEmpty(key)) {
                    assignDoubleArrayType(key, sqlExecutionContext);
                }
                // an operand whose dimensionality is not known until a bind variable is bound, as in
                // 'a + $1', compares with the key at run time
                return EqDoubleArrayFunctionFactory.isAlwaysUnequal(operandType, key.getType()) ? null : key;
            default:
                // an INTERVAL of another type equals no value
                return null;
        }
    }

    /**
     * Returns a key that none of the branches has, for the int and long hash maps to mark their
     * empty slots with. A map reads a slot holding that key as empty, so a branch with the key
     * would never match.
     */
    private static long unusedKey(LongList keys) {
        long key = -1;
        while (keys.indexOf(key) > -1) {
            key--;
        }
        return key;
    }

    private Function getCharSequenceKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch
    ) throws SqlException {
        final CharSequenceObjHashMap<Function> map = new CharSequenceObjHashMap<>();
        final ObjList<Function> argsToPoke = new ObjList<>();
        Function nullFunc = null;
        for (int i = 1; i < n; i += 2) {
            final Function fun = args.getQuick(i);
            final CharSequence key = SwitchFunctionFactory.getString(fun, null);
            if (key == null) {
                // a second NULL key could never match, as a repeated non-NULL key could not
                if (nullFunc != null) {
                    throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
                }
                nullFunc = args.getQuick(i + 1);
            } else {
                final int index = map.keyIndex(key);
                if (index < 0) {
                    throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
                }
                map.putAt(index, key, args.getQuick(i + 1));
                argsToPoke.add(args.getQuick(i + 1));
            }
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final CaseFunctionPicker picker;
        if (nullFunc == null) {
            picker = record -> {
                final CharSequence value = SwitchFunctionFactory.getString(keyFunction, record);
                if (value != null) {
                    final int index = map.keyIndex(value);
                    if (index < 0) {
                        return map.valueAtQuick(index);
                    }
                }
                return elseB;
            };
        } else {
            final Function nullFuncRef = nullFunc;
            picker = record -> {
                final CharSequence value = SwitchFunctionFactory.getString(keyFunction, record);
                if (value == null) {
                    return nullFuncRef;
                }
                final int index = map.keyIndex(value);
                if (index < 0) {
                    return map.valueAtQuick(index);
                }
                return elseB;
            };
            argsToPoke.add(nullFunc);
        }
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        return getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
    }

    /**
     * Matches a FLOAT or DOUBLE operand as '=' does, see {@link DoubleKeyIndex}.
     */
    private Function getDoubleKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch
    ) throws SqlException {
        final DoubleKeyIndex keys = new DoubleKeyIndex();
        final ObjList<Function> values = new ObjList<>();
        for (int i = 1; i < n; i += 2) {
            if (keys.add(getDouble(args.getQuick(i), null)) > -1) {
                throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
            }
            values.add(args.getQuick(i + 1));
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final CaseFunctionPicker picker = record -> {
            final int index = keys.indexOf(getDouble(keyFunction, record));
            return index > -1 ? values.getQuick(index) : elseB;
        };
        final ObjList<Function> argsToPoke = new ObjList<>(values);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        return getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
    }

    private Function getElseFunction(int valueType, Function elseBranch) {
        return elseBranch != null ? elseBranch : Constants.getNullConstant(valueType);
    }

    /**
     * Matches the operand as '=' does: the branch of the first key that '=' finds equal to the
     * operand's value is picked. Each key is converted to the operand's type as '=' does, see
     * {@link #toOperandKey}, and a key that '=' finds unequal to every value has no branch.
     */
    private Function getEqualityKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int operandType = keyFunction.getType();
        final KeyFinder finder = newKeyFinder(operandType);
        final ObjList<Function> keys = new ObjList<>();
        final ObjList<Function> branches = new ObjList<>();
        final ObjList<Function> unreachableBranches = new ObjList<>();
        try {
            for (int i = 1; i < n; i += 2) {
                final Function key = toOperandKey(args.getQuick(i), argPositions.getQuick(i), operandType, sqlExecutionContext);
                if (key == null) {
                    unreachableBranches.add(args.getQuick(i + 1));
                    continue;
                }
                if (key == args.getQuick(i)) {
                    // the picker holds the key now
                    args.setQuick(i, null);
                }
                keys.add(key);
                if (finder.add(key) > -1) {
                    throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
                }
                branches.add(args.getQuick(i + 1));
            }
        } catch (Throwable th) {
            Misc.freeObjList(keys);
            throw th;
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        if (keys.size() == 0 && ColumnType.isArray(operandType)) {
            // Like array equality, rule out incompatible dimensions without reading the
            // operand. Other types (e.g. a cast to DECIMAL) still evaluate the operand.
            branches.add(elseB);
            final Function result = CaseCommon.getCaseFunction(position, valueType, r -> elseB, branches);
            Misc.free(keyFunction);
            Misc.freeObjList(unreachableBranches);
            return result;
        }
        final EqualityKeyedPicker picker = new EqualityKeyedPicker(keyFunction, finder, keys, branches, elseB);
        final ObjList<Function> argsToPoke = new ObjList<>();
        argsToPoke.addAll(branches);
        argsToPoke.add(elseB);
        // the picker holds the operand
        argsToPoke.add(picker);
        final Function caseFunction;
        try {
            caseFunction = getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
        } catch (Throwable th) {
            // the caller frees the operand with the rest of args
            Misc.freeObjList(keys);
            throw th;
        }
        // The branch of a key that no value equals is never picked, and the CASE does not hold it.
        // Free it once the CASE exists: on an earlier error the caller frees it with args.
        Misc.freeObjList(unreachableBranches);
        return caseFunction;
    }

    private Function getIfElseFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int returnType,
            Function elseBranch
    ) throws SqlException {
        final CaseFunctionPicker picker;
        final ObjList<Function> argsToPoke;
        if (n == 3) {
            // only one conditional branch
            boolean value = args.getQuick(1).getBool(null);
            final Function branch = args.getQuick(2);

            final Function elseB = getElseFunction(returnType, elseBranch);

            if (value) {
                picker = record -> keyFunction.getBool(record) ? branch : elseB;
            } else {
                picker = record -> keyFunction.getBool(record) ? elseB : branch;
            }

            argsToPoke = new ObjList<>();
            argsToPoke.add(keyFunction);
            argsToPoke.add(elseB);
            argsToPoke.add(branch);

        } else if (n == 5) {
            final boolean a = args.getQuick(1).getBool(null);
            final Function branchA = args.getQuick(2);
            final boolean b = args.getQuick(3).getBool(null);
            final Function branchB = args.getQuick(4);

            if (a && b || !a && !b) {
                throw SqlException.$(argPositions.getQuick(3), "duplicate branch");
            }

            if (a) {
                picker = record -> keyFunction.getBool(record) ? branchA : branchB;
            } else {
                picker = record -> keyFunction.getBool(record) ? branchB : branchA;
            }

            argsToPoke = new ObjList<>();
            argsToPoke.add(keyFunction);
            argsToPoke.add(branchA);
            argsToPoke.add(branchB);
        } else {
            throw SqlException.$(argPositions.getQuick(5), "too many branches");
        }

        final Function caseFunction = getKeyedCaseFunction(position, returnType, keyFunction, picker, argsToPoke);
        if (n == 5) {
            // WHEN true and WHEN false leave the ELSE nothing to match, and the CASE does not hold
            // it. Free it once the CASE exists: on an earlier error the caller frees it with args.
            Misc.free(elseBranch);
        }
        return caseFunction;
    }

    private Function getIntKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch,
            IntMethod intMethod
    ) throws SqlException {
        final LongList keys = new LongList();
        for (int i = 1; i < n; i += 2) {
            keys.add(intMethod.getKey(args.getQuick(i), null));
        }
        final IntObjHashMap<Function> map = new IntObjHashMap<>(8, 0.5, (int) unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1; i < n; i += 2) {
            final int key = (int) keys.getQuick(i >> 1);
            final int index = map.keyIndex(key);
            if (index < 0) {
                throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
            }
            map.putAt(index, key, args.getQuick(i + 1));
            argsToPoke.add(args.getQuick(i + 1));
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final CaseFunctionPicker picker = record -> {
            final int index = map.keyIndex(intMethod.getKey(keyFunction, record));
            if (index < 0) {
                return map.valueAtQuick(index);
            }
            return elseB;
        };

        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
    }

    private Function getLongKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch,
            LongMethod longMethod
    ) throws SqlException {
        final LongList keys = new LongList();
        for (int i = 1; i < n; i += 2) {
            keys.add(longMethod.getKey(args.getQuick(i), null));
        }
        final LongObjHashMap<Function> map = new LongObjHashMap<>(8, 0.5, unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1; i < n; i += 2) {
            final long key = keys.getQuick(i >> 1);
            final int index = map.keyIndex(key);
            if (index < 0) {
                throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
            }
            map.putAt(index, key, args.getQuick(i + 1));
            argsToPoke.add(args.getQuick(i + 1));
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final CaseFunctionPicker picker = record -> {
            final int index = map.keyIndex(longMethod.getKey(keyFunction, record));
            if (index < 0) {
                return map.valueAtQuick(index);
            }
            return elseB;
        };
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
    }

    private Function getSymbolKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            SymbolFunction keyFunction,
            int valueType,
            Function elseBranch
    ) throws SqlException {
        final ObjList<String> strKeys = new ObjList<>();
        final ObjList<Function> keyBranches = new ObjList<>();
        final ObjList<Function> argsToPoke = new ObjList<>();
        Function nullFunc = null;
        for (int i = 1; i < n; i += 2) {
            final Function fun = args.getQuick(i);
            final CharSequence key = getString(fun, null);
            if (key == null) {
                // a second NULL key could never match, as a repeated non-NULL key could not
                if (nullFunc != null) {
                    throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
                }
                nullFunc = args.getQuick(i + 1);
            } else {
                for (int j = 0, m = strKeys.size(); j < m; j++) {
                    if (Chars.equals(strKeys.getQuick(j), key)) {
                        throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
                    }
                }
                strKeys.add(key.toString());
                keyBranches.add(args.getQuick(i + 1));
                argsToPoke.add(args.getQuick(i + 1));
            }
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final int branchCount = strKeys.size();

        // When there's a single WHEN branch, no NULL branch, INT return type, and
        // both THEN/ELSE are constants, compile into a direct int comparison.
        // Example: CASE sym WHEN 'buy' THEN 1 ELSE -1 END
        if (branchCount == 1
                && nullFunc == null
                && ColumnType.tagOf(valueType) == ColumnType.INT
                && keyBranches.getQuick(0).isConstant()
                && elseB.isConstant()
        ) {
            final Function constIntFunction = new SymbolSwitchConstIntFunction(
                    keyFunction,
                    strKeys.getQuick(0),
                    keyBranches.getQuick(0).getInt(null),
                    elseB.getInt(null)
            );
            // the function keeps only the values of the THEN and ELSE constants
            Misc.free(keyBranches.getQuick(0));
            Misc.free(elseBranch);
            return constIntFunction;
        }

        final SymbolPicker picker;
        if (branchCount == 1) {
            picker = new SymbolSwitchSinglePicker(
                    keyFunction, strKeys.getQuick(0), keyBranches.getQuick(0), nullFunc, elseB
            );
        } else if (branchCount == 2) {
            picker = new SymbolSwitchDualPicker(
                    keyFunction,
                    strKeys.getQuick(0), keyBranches.getQuick(0),
                    strKeys.getQuick(1), keyBranches.getQuick(1),
                    nullFunc, elseB
            );
        } else {
            picker = new SymbolSwitchPicker(keyFunction, strKeys, keyBranches, nullFunc, elseB);
        }
        if (nullFunc != null) {
            argsToPoke.add(nullFunc);
        }
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        // picker must be last so its init() runs after keyFunction is initialized
        argsToPoke.add(picker);
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    private Function getTimestampKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int valueType,
            Function elseBranch,
            int timestampType
    ) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final LongList keys = new LongList();
        for (int i = 1; i < n; i += 2) {
            final Function fun = args.getQuick(i);
            keys.add(driver.from(fun.getTimestamp(null), ColumnType.getTimestampType(fun.getType())));
        }
        final LongObjHashMap<Function> map = new LongObjHashMap<>(8, 0.5, unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1; i < n; i += 2) {
            final long key = keys.getQuick(i >> 1);
            final int index = map.keyIndex(key);
            if (index < 0) {
                throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
            }
            map.putAt(index, key, args.getQuick(i + 1));
            argsToPoke.add(args.getQuick(i + 1));
        }

        final Function elseB = getElseFunction(valueType, elseBranch);
        final CaseFunctionPicker picker = record -> {
            final int index = map.keyIndex(keyFunction.getTimestamp(record));
            if (index < 0) {
                return map.valueAtQuick(index);
            }
            return elseB;
        };
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return getKeyedCaseFunction(position, valueType, keyFunction, picker, argsToPoke);
    }

    @FunctionalInterface
    private interface IntMethod {
        int getKey(Function function, Record record);
    }

    /**
     * Finds the first of the keys of a CASE that '=' finds equal to the operand's value.
     */
    private interface KeyFinder {

        /**
         * Appends a key: NULL or a constant of the operand's type.
         *
         * @return the index of the first earlier key that '=' finds equal to the key, or -1 when
         * there is none
         */
        int add(Function key);

        /**
         * Returns the index of the first key that '=' finds equal to the operand's value, or -1
         * when there is none.
         */
        int indexOf(Function operand, Record record);

        boolean isThreadSafe();
    }

    @FunctionalInterface
    private interface LongMethod {
        long getKey(Function function, Record record);
    }

    @FunctionalInterface
    private interface ValueEquality<T> {
        boolean isEqual(T value, T key);
    }

    @FunctionalInterface
    private interface ValueReader<T> {
        T read(Function function, Record record);
    }

    @FunctionalInterface
    private interface WideKeyLookup {
        int apply(long l0, long l1, long l2, long l3);
    }

    /**
     * Passes the bits of a value to a lookup in the keys, as up to four longs.
     */
    @FunctionalInterface
    private interface WideKeyReader {
        int read(Function function, Record record, WideKeyLookup keys);
    }

    /**
     * Picks the branch of the first key that '=' finds equal to the operand's value. A function of
     * the operand, which the CASE holds among its args in the operand's place: the keys are
     * constants, so the CASE is constant, runtime constant or thread-safe as the operand is, unless
     * reading the operand needs state of the picker's own. The CASE frees the keys with it.
     */
    private static class EqualityKeyedPicker extends IntFunction implements CaseFunctionPicker, UnaryFunction {
        private final ObjList<Function> branches;
        private final Function elseFunc;
        private final KeyFinder finder;
        private final Function keyFunction;
        private final ObjList<Function> keys;

        EqualityKeyedPicker(
                Function keyFunction,
                KeyFinder finder,
                ObjList<Function> keys,
                ObjList<Function> branches,
                Function elseFunc
        ) {
            this.keyFunction = keyFunction;
            this.finder = finder;
            this.keys = keys;
            this.branches = branches;
            this.elseFunc = elseFunc;
        }

        @Override
        public void close() {
            Misc.freeObjList(keys);
            UnaryFunction.super.close();
        }

        @Override
        public Function getArg() {
            return keyFunction;
        }

        @Override
        public int getInt(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isThreadSafe() {
            return finder.isThreadSafe() && UnaryFunction.super.isThreadSafe();
        }

        @Override
        public @NotNull Function pick(Record record) {
            final int index = finder.indexOf(keyFunction, record);
            return index > -1 ? branches.getQuick(index) : elseFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("switch(").val(keyFunction);
            for (int i = 0, n = keys.size(); i < n; i++) {
                sink.val(',').val(keys.getQuick(i)).val(',').val(branches.getQuick(i));
            }
            sink.val(',').val(elseFunc).val(')');
        }
    }

    /**
     * Compares the operand's value with each key in turn, for a type whose equal values need not
     * have equal bits.
     */
    private static class LinearKeyFinder<T> implements KeyFinder {
        private final ValueEquality<T> equality;
        private final ObjList<T> keys = new ObjList<>();
        private final ValueReader<T> reader;

        LinearKeyFinder(ValueReader<T> reader, ValueEquality<T> equality) {
            this.reader = reader;
            this.equality = equality;
        }

        @Override
        public int add(Function key) {
            final T value = reader.read(key, null);
            final int index = indexOf(value);
            if (index < 0) {
                keys.add(value);
            }
            return index;
        }

        @Override
        public int indexOf(Function operand, Record record) {
            return indexOf(reader.read(operand, record));
        }

        @Override
        public boolean isThreadSafe() {
            return true;
        }

        private int indexOf(T value) {
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (equality.isEqual(value, keys.getQuick(i))) {
                    return i;
                }
            }
            return -1;
        }
    }

    /**
     * Base class for symbol CASE pickers that resolve string constants to int keys at
     * init time and compare by int at runtime. Extends IntFunction so the picker can
     * participate in the MultiArgFunction.init() lifecycle when added to the CaseFunction's
     * args list.
     */
    private abstract static class SymbolPicker extends IntFunction implements CaseFunctionPicker {
        protected final Function elseFunc;
        protected final SymbolFunction keyFunction;
        protected final Function nullFunc;

        SymbolPicker(SymbolFunction keyFunction, Function nullFunc, Function elseFunc) {
            this.keyFunction = keyFunction;
            this.nullFunc = nullFunc;
            this.elseFunc = elseFunc;
        }

        @Override
        public int getInt(Record rec) {
            throw new UnsupportedOperationException();
        }

        protected Function pickNull() {
            return nullFunc != null ? nullFunc : elseFunc;
        }

        protected void toPlanSwitchPrefix(PlanSink sink) {
            sink.val("switch(").val(keyFunction).val(',');
        }

        protected void toPlanSwitchSuffix(PlanSink sink) {
            if (nullFunc != null) {
                sink.val(",null,").val(nullFunc);
            }
            sink.val(',').val(elseFunc).val(')');
        }
    }

    /**
     * Inlined CASE for symbol-keyed single-branch switch with constant int results.
     * Compiles {@code CASE symbol WHEN 'value' THEN int_const ELSE int_const END}
     * into a direct int comparison without picker/CaseFunction virtual dispatch.
     * <p>
     * NULL key handling: {@code SymbolTable.VALUE_IS_NULL} (INT_NULL) never equals
     * a valid resolved key (>= 0) or VALUE_NOT_FOUND (-2), so NULL naturally maps
     * to the else value without an explicit check.
     */
    private static class SymbolSwitchConstIntFunction extends IntFunction {
        // The wide getters serve the same two constants, so widen them once here rather than
        // per row. A no-ELSE branch yields elseValue == INT_NULL, and Numbers.intToLong /
        // intToDouble / intToFloat map that onto the matching wide NULL exactly as the base
        // IntFunction getters do; a raw ternary over the int constants would instead widen
        // INT_NULL to -2147483648 / -2.147e9 and corrupt a wide-type CAST reading these getters.
        // getTimestamp() keeps the base IntFunction implementation, which spells it
        // Numbers.intToLong(getInt()) and so already returns what longThenValue / longElseValue
        // hold; getDate() and getLong() override it only to read the pre-widened constant instead
        // of calling Numbers.intToLong per row.
        private final double doubleElseValue;
        private final double doubleThenValue;
        private final int elseValue;
        private final float floatElseValue;
        private final float floatThenValue;
        private final SymbolFunction keyFunction;
        private final long longElseValue;
        private final long longThenValue;
        private final String strKey;
        private final int thenValue;
        private int resolvedKey;

        SymbolSwitchConstIntFunction(
                SymbolFunction keyFunction,
                String strKey,
                int thenValue,
                int elseValue
        ) {
            this.keyFunction = keyFunction;
            this.strKey = strKey;
            this.thenValue = thenValue;
            this.elseValue = elseValue;
            this.longThenValue = Numbers.intToLong(thenValue);
            this.longElseValue = Numbers.intToLong(elseValue);
            this.doubleThenValue = Numbers.intToDouble(thenValue);
            this.doubleElseValue = Numbers.intToDouble(elseValue);
            this.floatThenValue = Numbers.intToFloat(thenValue);
            this.floatElseValue = Numbers.intToFloat(elseValue);
        }

        @Override
        public void close() {
            Misc.free(keyFunction);
        }

        @Override
        public long getDate(Record rec) {
            return keyFunction.getInt(rec) == resolvedKey ? longThenValue : longElseValue;
        }

        @Override
        public double getDouble(Record rec) {
            return keyFunction.getInt(rec) == resolvedKey ? doubleThenValue : doubleElseValue;
        }

        @Override
        public float getFloat(Record rec) {
            return keyFunction.getInt(rec) == resolvedKey ? floatThenValue : floatElseValue;
        }

        @Override
        public int getInt(Record rec) {
            return keyFunction.getInt(rec) == resolvedKey ? thenValue : elseValue;
        }

        @Override
        public long getLong(Record rec) {
            return keyFunction.getInt(rec) == resolvedKey ? longThenValue : longElseValue;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            keyFunction.init(symbolTableSource, executionContext);
            final StaticSymbolTable symbolTable = keyFunction.getStaticSymbolTable();
            assert symbolTable != null;
            resolvedKey = symbolTable.keyOf(strKey);
        }

        @Override
        public boolean supportsParallelism() {
            return keyFunction.supportsParallelism();
        }

        @Override
        public boolean supportsRandomAccess() {
            return keyFunction.supportsRandomAccess();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("switch(").val(keyFunction)
                    .val(",'").val(strKey).val("',").val(thenValue)
                    .val(',').val(elseValue).val(')');
        }
    }

    /**
     * Two-branch specialization: two direct int comparisons, no hash map.
     */
    private static class SymbolSwitchDualPicker extends SymbolPicker {
        private final Function branch1;
        private final Function branch2;
        private final String strKey1;
        private final String strKey2;
        private int resolvedKey1;
        private int resolvedKey2;

        SymbolSwitchDualPicker(
                SymbolFunction keyFunction,
                String strKey1, Function branch1,
                String strKey2, Function branch2,
                Function nullFunc,
                Function elseFunc
        ) {
            super(keyFunction, nullFunc, elseFunc);
            this.strKey1 = strKey1;
            this.branch1 = branch1;
            this.strKey2 = strKey2;
            this.branch2 = branch2;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            final StaticSymbolTable symbolTable = keyFunction.getStaticSymbolTable();
            assert symbolTable != null;
            resolvedKey1 = symbolTable.keyOf(strKey1);
            resolvedKey2 = symbolTable.keyOf(strKey2);
        }

        @Override
        public @NotNull Function pick(Record record) {
            final int symbolKey = keyFunction.getInt(record);
            if (symbolKey == SymbolTable.VALUE_IS_NULL) {
                return pickNull();
            }
            if (symbolKey == resolvedKey1) {
                return branch1;
            }
            if (symbolKey == resolvedKey2) {
                return branch2;
            }
            return elseFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            toPlanSwitchPrefix(sink);
            sink.val('\'').val(strKey1).val("',").val(branch1);
            sink.val(",'").val(strKey2).val("',").val(branch2);
            toPlanSwitchSuffix(sink);
        }
    }

    /**
     * General multi-branch picker: resolves keys into IntObjHashMap for O(1) lookup.
     */
    private static class SymbolSwitchPicker extends SymbolPicker {
        private final IntObjHashMap<Function> intMap = new IntObjHashMap<>();
        private final ObjList<Function> keyBranches;
        private final ObjList<String> strKeys;

        SymbolSwitchPicker(
                SymbolFunction keyFunction,
                ObjList<String> strKeys,
                ObjList<Function> keyBranches,
                Function nullFunc,
                Function elseFunc
        ) {
            super(keyFunction, nullFunc, elseFunc);
            this.strKeys = strKeys;
            this.keyBranches = keyBranches;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            intMap.clear();
            final StaticSymbolTable symbolTable = keyFunction.getStaticSymbolTable();
            assert symbolTable != null;
            for (int i = 0, n = strKeys.size(); i < n; i++) {
                final int symbolKey = symbolTable.keyOf(strKeys.getQuick(i));
                if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                    intMap.put(symbolKey, keyBranches.getQuick(i));
                }
            }
        }

        @Override
        public @NotNull Function pick(Record record) {
            final int symbolKey = keyFunction.getInt(record);
            if (symbolKey == SymbolTable.VALUE_IS_NULL) {
                return pickNull();
            }
            final int index = intMap.keyIndex(symbolKey);
            if (index < 0) {
                return intMap.valueAtQuick(index);
            }
            return elseFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            toPlanSwitchPrefix(sink);
            for (int i = 0, n = strKeys.size(); i < n; i++) {
                if (i > 0) {
                    sink.val(',');
                }
                sink.val('\'').val(strKeys.getQuick(i)).val("',").val(keyBranches.getQuick(i));
            }
            toPlanSwitchSuffix(sink);
        }
    }

    /**
     * Single-branch specialization: one direct int comparison, no hash map.
     */
    private static class SymbolSwitchSinglePicker extends SymbolPicker {
        private final Function branch;
        private final String strKey;
        private int resolvedKey;

        SymbolSwitchSinglePicker(
                SymbolFunction keyFunction,
                String strKey,
                Function branch,
                Function nullFunc,
                Function elseFunc
        ) {
            super(keyFunction, nullFunc, elseFunc);
            this.strKey = strKey;
            this.branch = branch;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            final StaticSymbolTable symbolTable = keyFunction.getStaticSymbolTable();
            assert symbolTable != null;
            resolvedKey = symbolTable.keyOf(strKey);
        }

        @Override
        public @NotNull Function pick(Record record) {
            final int symbolKey = keyFunction.getInt(record);
            if (symbolKey == SymbolTable.VALUE_IS_NULL) {
                return pickNull();
            }
            if (symbolKey == resolvedKey) {
                return branch;
            }
            return elseFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            toPlanSwitchPrefix(sink);
            sink.val('\'').val(strKey).val("',").val(branch);
            toPlanSwitchSuffix(sink);
        }
    }

    /**
     * Looks the operand's value up by its bits, see {@link WideKeyIndex}.
     */
    private static class WideKeyFinder implements KeyFinder {
        private final WideKeyLookup add;
        private final WideKeyLookup indexOf;
        private final boolean isThreadSafe;
        private final WideKeyReader reader;

        WideKeyFinder(WideKeyReader reader, boolean isThreadSafe) {
            final WideKeyIndex index = new WideKeyIndex();
            this.add = index::add;
            this.indexOf = index::indexOf;
            this.reader = reader;
            this.isThreadSafe = isThreadSafe;
        }

        @Override
        public int add(Function key) {
            return reader.read(key, null, add);
        }

        @Override
        public int indexOf(Function operand, Record record) {
            return reader.read(operand, record, indexOf);
        }

        @Override
        public boolean isThreadSafe() {
            return isThreadSafe;
        }
    }
}
