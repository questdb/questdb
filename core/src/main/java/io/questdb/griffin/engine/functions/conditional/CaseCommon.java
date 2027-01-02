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
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.*;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LongIntHashMap;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.ColumnType.*;

public class CaseCommon {
    /**
     * The fold of no CASE-like value, see {@link #foldValueType}.
     */
    static final long EMPTY_FOLD = Numbers.encodeLowHighInts(-1, -1);
    private static final LongObjHashMap<FunctionFactory> castFactories = new LongObjHashMap<>();
    private static final ObjList<CaseFunctionConstructor> constructors = new ObjList<>(NULL + 1);
    private static final FiberLocal<IntList> tlArgPositions = new FiberLocal<>(IntList::new);
    private static final FiberLocal<ObjList<Function>> tlArgs = new FiberLocal<>(ObjList::new);
    private static final FiberLocal<Uuid> tlUuid = new FiberLocal<>(Uuid::new);
    private static final LongIntHashMap typeEscalationMap = new LongIntHashMap();

    public static Function getCastFunction(
            Function arg,
            int argPosition,
            int toType,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        int argType = arg.getType();
        if (argType == toType) {
            // a decimal cast to its own type would still wrap the value, and is not thread-safe
            return arg;
        }
        if (isNull(argType)) {
            // Close the argument the NULL constant replaces, should it hold native memory. An
            // all-NULL CASE already folds to the NULL literal in getCaseFunction(). A caller that
            // frees the argument again after an error finds nothing left to free.
            Misc.free(arg);
            return Constants.getNullConstant(toType);
        }
        if (ColumnType.isArray(argType)) {
            assert argType == toType; // no type escalation for arrays
            return arg;
        }
        if (ColumnType.isDecimal(toType)) {
            final Function cast = DecimalUtil.getImplicitCastFunction(arg, argPosition, toType, sqlExecutionContext);
            if (cast != arg && cast instanceof ConstantFunction) {
                // the cast of a constant is a new constant that keeps nothing of the argument
                Misc.free(arg);
            }
            return cast;
        }
        final int keyIndex = castFactories.keyIndex(Numbers.encodeLowHighInts(argType, toType));
        if (keyIndex < 0) {
            FunctionFactory factory = castFactories.valueAt(keyIndex);
            // the arguments of cast(): the value and the constant of the target type
            ObjList<Function> args = tlArgs.get();
            args.clear();
            args.add(arg);
            args.add(Constants.getTypeConstant(toType));

            IntList argPositions = tlArgPositions.get();
            argPositions.clear();
            argPositions.add(argPosition);
            argPositions.add(argPosition);
            return factory.newInstance(0, args, argPositions, configuration, sqlExecutionContext);
        }

        return arg;
    }

    @TestOnly
    public static int getCommonType(int commonType, int valueType, int valuePos, String undefinedErrorMsg) throws SqlException {
        if (isUndefined(valueType)) {
            throw SqlException.$(valuePos, undefinedErrorMsg);
        }
        final int type = getCommonTypeOrUndefined(commonType, valueType);
        if (type == UNDEFINED) {
            throw inconvertibleTypes(valuePos, valueType, commonType);
        }
        return type;
    }

    /**
     * Whether a CASE-like value of the given type converts to the common type of all the values: a cast reads it as
     * that type, or the value reads as that type itself.
     */
    public static boolean isConvertible(int valueType, int commonType) {
        return valueType == commonType
                || getCommonTypeOrUndefined(commonType, valueType) == commonType
                || hasCastFactory(valueType, commonType);
    }

    @NotNull
    private static CaseFunctionConstructor getCaseFunctionConstructor(int position, int returnType) throws SqlException {
        final CaseFunctionConstructor constructor = constructors.getQuick(tagOf(returnType));
        if (constructor == null) {
            throw SqlException.$(position, "unsupported CASE value type '").put(nameOf(returnType)).put('\'');
        }
        return constructor;
    }

    private static SqlException inconvertibleTypes(int valuePos, int valueType, int commonType) {
        if (!(ColumnType.isArray(commonType) && ColumnType.isArray(valueType))
                && (ColumnType.isDecimal(commonType) || ColumnType.isDecimal(valueType))) {
            commonType = DecimalUtil.getImplicitCastType(commonType);
            valueType = DecimalUtil.getImplicitCastType(valueType);
        }
        return SqlException.inconvertibleTypes(valuePos, valueType, ColumnType.nameOf(valueType), commonType, ColumnType.nameOf(commonType));
    }

    /**
     * Checks the THEN values of a CASE or SWITCH, every second argument from {@code firstThenIndex} on, and then its
     * ELSE value, the last argument when the THEN values do not end there, see {@link #checkValueType}.
     */
    static long checkBranchValueTypes(long fold, IntList argTypes, int firstThenIndex) {
        final int n = argTypes.size();
        for (int i = firstThenIndex; i < n; i += 2) {
            fold = checkValueType(fold, argTypes.getQuick(i), i);
        }
        if ((n - firstThenIndex) % 2 == 0) {
            fold = checkValueType(fold, argTypes.getQuick(n - 1), n - 1);
        }
        return fold;
    }

    /**
     * Checks one CASE-like value against the common type of the fold of all the values, see {@link #foldValueType}.
     * That type can be one the value does not convert to: CHAR and SYMBOL fold into STRING and STRING into IPv4, but
     * neither CHAR nor SYMBOL converts to IPv4. Returns the fold, or the fold that fails at the value when it does not
     * convert; a failed fold stays as it is.
     *
     * @param valueIndex the argument index of the value
     */
    static long checkValueType(long fold, int valueType, int valueIndex) {
        if (getFoldFailureIndex(fold) >= 0 || isConvertible(valueType, getFoldCommonType(fold))) {
            return fold;
        }
        return Numbers.encodeLowHighInts(getFoldCommonType(fold), valueIndex);
    }

    /**
     * The error of the value a fold failed at, see {@link #foldValueType} and {@link #checkValueType}.
     *
     * @param valueType the type of the value at {@link #getFoldFailureIndex}
     * @param valuePos  the position of that value
     */
    static SqlException foldError(long fold, int valueType, int valuePos, String undefinedErrorMsg) {
        return isUndefined(valueType) ? SqlException.$(valuePos, undefinedErrorMsg) : inconvertibleTypes(valuePos, valueType, getFoldCommonType(fold));
    }

    /**
     * Folds one more CASE-like value into the fold of the values before it: their common type, and the argument
     * index of the first value that does not fold, -1 while every value folds, packed by
     * {@link Numbers#encodeLowHighInts}. A failed fold keeps the common type of the values before the failing one.
     * Each value of a fold of all the values then goes through {@link #checkValueType}.
     *
     * @param fold       the fold of the values before this one, {@link #EMPTY_FOLD} before the first value
     * @param valueIndex the argument index of the value
     */
    static long foldValueType(long fold, int valueType, int valueIndex) {
        if (getFoldFailureIndex(fold) >= 0) {
            return fold;
        }
        final int commonType = getFoldCommonType(fold);
        final int type = getCommonTypeOrUndefined(commonType, valueType);
        return type != UNDEFINED ? Numbers.encodeLowHighInts(type, -1) : Numbers.encodeLowHighInts(commonType, valueIndex);
    }

    static Function getCaseFunction(int position, int returnType, CaseFunctionPicker picker, ObjList<Function> args) throws SqlException {
        if (isNull(returnType)) {
            // Every THEN and ELSE value is NULL, so the CASE returns NULL on every row, whatever its
            // conditions say. Return the NULL literal, as null + x returns a NULL constant: a parent
            // then resolves and reads the CASE as it does NULL, e.g. (CASE ... END)::int binds
            // cast(oV). Nothing reads the conditions any more, so free them here.
            Misc.freeObjList(args);
            return NullConstant.NULL;
        }
        if (isGeoHash(returnType)) {
            return switch (tagOf(returnType)) {
                case GEOBYTE -> new GeoByteCaseFunction(returnType, picker, args);
                case GEOSHORT -> new GeoShortCaseFunction(returnType, picker, args);
                case GEOINT -> new GeoIntCaseFunction(returnType, picker, args);
                default -> new GeoLongCaseFunction(returnType, picker, args);
            };
        }
        if (ColumnType.isArray(returnType)) {
            return new ArrayCaseFunction(returnType, picker, args);
        }

        return getCaseFunctionConstructor(position, returnType).getInstance(position, picker, args, returnType);
    }

    /**
     * The type of the function {@link #getCaseFunction} builds for the given common value type.
     */
    static int getCaseFunctionType(int returnType) {
        return tagOf(returnType) == SYMBOL ? STRING : returnType;
    }

    /**
     * The common type of CASE-like values after folding in one more value type, or {@link ColumnType#UNDEFINED}
     * when the value is a bind variable or does not convert to the common type.
     *
     * @param commonType the common type so far, -1 before the first value
     */
    static int getCommonTypeOrUndefined(int commonType, int valueType) {
        if (isUndefined(valueType)) {
            return UNDEFINED;
        }
        if (commonType == -1 || isNull(commonType) || commonType == UNDEFINED) {
            return valueType;
        }
        if (isNull(valueType)) {
            return commonType;
        }
        if (ColumnType.isArray(commonType) && ColumnType.isArray(valueType)) {
            return commonType == valueType ? commonType : UNDEFINED;
        }
        if (commonType == valueType && (ColumnType.isGeoHash(commonType) || ColumnType.isInterval(commonType))) {
            return commonType;
        }
        if (ColumnType.isDecimal(commonType) || ColumnType.isDecimal(valueType)) {
            if (commonType == valueType) {
                return commonType;
            }
            final int commonDecimalType = DecimalUtil.getImplicitCastType(commonType);
            final int valueDecimalType = DecimalUtil.getImplicitCastType(valueType);
            if (commonDecimalType == 0 || valueDecimalType == 0) {
                return UNDEFINED;
            }
            return ResultTypes.decimalUnion(commonDecimalType, valueDecimalType);
        }
        final int type = typeEscalationMap.get(Numbers.encodeLowHighInts(commonType, valueType));
        return type == LongIntHashMap.NO_ENTRY_VALUE ? UNDEFINED : type;
    }

    /**
     * The common type of the values a fold folded: all of them, or the values before the one {@link #foldValueType}
     * failed at.
     */
    static int getFoldCommonType(long fold) {
        return Numbers.decodeLowInt(fold);
    }

    /**
     * The argument index of the value a fold failed at, -1 when every value folded.
     */
    static int getFoldFailureIndex(long fold) {
        return Numbers.decodeHighInt(fold);
    }

    static void checkCaseConstructor(int position, int returnType) throws SqlException {
        if (isNull(returnType) || isGeoHash(returnType) || ColumnType.isArray(returnType)) {
            return;
        }
        getCaseFunctionConstructor(position, returnType);
    }

    static void validateBoundCast(BoundExpression arg, int argPosition, int toType) throws SqlException {
        final int argType = arg.getDataType();
        if (argType == toType || isNull(argType) || !(arg instanceof ConstantExpression constant)) {
            return;
        }
        if (toType == IPv4) {
            if (argType == STRING) {
                final CharSequence value = constant.getText();
                if (value != null && !value.isEmpty()) {
                    try {
                        Numbers.parseIPv4(value);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid IPv4 constant");
                    }
                }
            } else if (argType == VARCHAR) {
                final Utf8Sequence value = constant.getVarcharValue();
                if (value != null && value.size() > 0) {
                    try {
                        Numbers.parseIPv4(value);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid IPv4 constant");
                    }
                }
            }
        } else if (toType == UUID) {
            if (argType == STRING) {
                final CharSequence value = constant.getText();
                if (value != null && !value.isEmpty()) {
                    try {
                        tlUuid.get().of(value);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid UUID constant");
                    }
                }
            } else if (argType == VARCHAR) {
                final Utf8Sequence value = constant.getVarcharValue();
                if (value != null && value.size() > 0) {
                    try {
                        tlUuid.get().of(value);
                    } catch (NumericException e) {
                        throw SqlException.$(argPosition, "invalid UUID constant");
                    }
                }
            }
        }
    }

    public static boolean hasCastFactory(int fromType, int toType) {
        return castFactories.keyIndex(Numbers.encodeLowHighInts(fromType, toType)) < 0;
    }

    static {
        // self for all
        castFactories.put(Numbers.encodeLowHighInts(BYTE, LONG256), new CastByteToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, STRING), new CastByteToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, VARCHAR), new CastByteToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, SYMBOL), new CastByteToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, CHAR), new CastByteToCharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, DATE), new CastByteToDateFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, TIMESTAMP_MICRO), new CastByteToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BYTE, TIMESTAMP_NANO), new CastByteToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, LONG256), new CastCharToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, STRING), new CastCharToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, VARCHAR), new CastCharToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, SYMBOL), new CastCharToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, DATE), new CastCharToDateFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, TIMESTAMP_MICRO), new CastCharToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(CHAR, TIMESTAMP_NANO), new CastCharToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, LONG256), new CastShortToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, STRING), new CastShortToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, VARCHAR), new CastShortToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, SYMBOL), new CastShortToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, DATE), new CastShortToDateFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, TIMESTAMP_MICRO), new CastShortToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(SHORT, TIMESTAMP_NANO), new CastShortToTimestampFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, LONG256), new CastIntToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, STRING), new CastIntToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, VARCHAR), new CastIntToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(IPv4, STRING), new CastIPv4ToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(IPv4, VARCHAR), new CastIPv4ToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(STRING, IPv4), new CastStrToIPv4FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(VARCHAR, IPv4), new CastVarcharToIPv4FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, IPv4), new CastIntToIPv4FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(IPv4, INT), new CastIPv4ToIntFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, SYMBOL), new CastIntToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, SHORT), new CastIntToShortFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(INT, BYTE), new CastIntToByteFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, LONG256), new CastLongToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, STRING), new CastLongToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, VARCHAR), new CastLongToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, SYMBOL), new CastLongToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, INT), new CastLongToIntFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, SHORT), new CastLongToShortFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG, BYTE), new CastLongToByteFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(FLOAT, LONG256), new CastFloatToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(FLOAT, STRING), new CastFloatToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(FLOAT, VARCHAR), new CastFloatToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(FLOAT, SYMBOL), new CastFloatToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(FLOAT, DATE), new CastFloatToDateFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DOUBLE, LONG256), new CastDoubleToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DOUBLE, STRING), new CastDoubleToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DOUBLE, VARCHAR), new CastDoubleToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DOUBLE, SYMBOL), new CastDoubleToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DATE, LONG256), new CastDateToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DATE, STRING), new CastDateToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DATE, VARCHAR), new CastDateToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(DATE, SYMBOL), new CastDateToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, LONG256), new CastTimestampToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, STRING), new CastTimestampToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, VARCHAR), new CastTimestampToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, SYMBOL), new CastTimestampToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(BOOLEAN, LONG256), new CastBooleanToLong256FunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG256, STRING), new CastLong256ToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG256, VARCHAR), new CastLong256ToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(LONG256, SYMBOL), new CastLong256ToSymbolFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(UUID, STRING), new CastUuidToStrFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(UUID, VARCHAR), new CastUuidToVarcharFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(STRING, UUID), new CastStrToUuidFunctionFactory());
        castFactories.put(Numbers.encodeLowHighInts(VARCHAR, UUID), new CastVarcharToUuidFunctionFactory());
    }

    static {
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, BYTE), BYTE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, SHORT), SHORT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, INT), INT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, LONG), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, FLOAT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BYTE, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(CHAR, CHAR), CHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(CHAR, STRING), STRING);
        typeEscalationMap.put(Numbers.encodeLowHighInts(CHAR, VARCHAR), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(CHAR, SYMBOL), STRING);

        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, BYTE), SHORT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, SHORT), SHORT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, INT), INT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, LONG), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, FLOAT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SHORT, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, BYTE), INT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, SHORT), INT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, INT), INT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, LONG), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, FLOAT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(INT, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(IPv4, IPv4), IPv4);
        typeEscalationMap.put(Numbers.encodeLowHighInts(IPv4, STRING), IPv4);
        typeEscalationMap.put(Numbers.encodeLowHighInts(IPv4, VARCHAR), IPv4);

        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, BYTE), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, SHORT), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, INT), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, LONG), LONG);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, FLOAT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, BYTE), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, SHORT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, INT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, LONG), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, FLOAT), FLOAT);
        typeEscalationMap.put(Numbers.encodeLowHighInts(FLOAT, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, BYTE), DOUBLE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, SHORT), DOUBLE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, INT), DOUBLE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, LONG), DOUBLE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, FLOAT), DOUBLE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(DOUBLE, DOUBLE), DOUBLE);

        typeEscalationMap.put(Numbers.encodeLowHighInts(DATE, DATE), DATE);
        typeEscalationMap.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, TIMESTAMP_MICRO), TIMESTAMP_MICRO);
        typeEscalationMap.put(Numbers.encodeLowHighInts(TIMESTAMP_NANO, TIMESTAMP_NANO), TIMESTAMP_NANO);
        typeEscalationMap.put(Numbers.encodeLowHighInts(TIMESTAMP_MICRO, TIMESTAMP_NANO), TIMESTAMP_NANO);
        typeEscalationMap.put(Numbers.encodeLowHighInts(TIMESTAMP_NANO, TIMESTAMP_MICRO), TIMESTAMP_NANO);

        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, STRING), STRING);
        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, SYMBOL), STRING);
        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, VARCHAR), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, CHAR), STRING);
        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, UUID), UUID);
        typeEscalationMap.put(Numbers.encodeLowHighInts(STRING, IPv4), IPv4);

        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, STRING), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, VARCHAR), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, SYMBOL), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, CHAR), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, UUID), UUID);
        typeEscalationMap.put(Numbers.encodeLowHighInts(VARCHAR, IPv4), IPv4);

        typeEscalationMap.put(Numbers.encodeLowHighInts(SYMBOL, STRING), STRING);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SYMBOL, VARCHAR), VARCHAR);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SYMBOL, SYMBOL), SYMBOL);
        typeEscalationMap.put(Numbers.encodeLowHighInts(SYMBOL, CHAR), STRING);

        typeEscalationMap.put(Numbers.encodeLowHighInts(BOOLEAN, BOOLEAN), BOOLEAN);

        typeEscalationMap.put(Numbers.encodeLowHighInts(UUID, UUID), UUID);
        typeEscalationMap.put(Numbers.encodeLowHighInts(UUID, STRING), UUID);
        typeEscalationMap.put(Numbers.encodeLowHighInts(UUID, VARCHAR), UUID);

        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG128, LONG128), LONG128);
        typeEscalationMap.put(Numbers.encodeLowHighInts(LONG256, LONG256), LONG256);
        typeEscalationMap.put(Numbers.encodeLowHighInts(BINARY, BINARY), BINARY);
    }

    static {
        constructors.set(UNDEFINED, NULL + 1, null);
        constructors.extendAndSet(STRING, (position, picker, args, returnType) -> new StrCaseFunction(picker, args));
        constructors.extendAndSet(INT, (position, picker, args, returnType) -> new IntCaseFunction(picker, args));
        constructors.extendAndSet(LONG, (position, picker, args, returnType) -> new LongCaseFunction(picker, args));
        constructors.extendAndSet(BYTE, (position, picker, args, returnType) -> new ByteCaseFunction(picker, args));
        constructors.extendAndSet(BOOLEAN, (position, picker, args, returnType) -> new BooleanCaseFunction(picker, args));
        constructors.extendAndSet(SHORT, (position, picker, args, returnType) -> new ShortCaseFunction(picker, args));
        constructors.extendAndSet(CHAR, (position, picker, args, returnType) -> new CharCaseFunction(picker, args));
        constructors.extendAndSet(FLOAT, (position, picker, args, returnType) -> new FloatCaseFunction(picker, args));
        constructors.extendAndSet(DOUBLE, (position, picker, args, returnType) -> new DoubleCaseFunction(picker, args));
        constructors.extendAndSet(LONG256, (position, picker, args, returnType) -> new Long256CaseFunction(picker, args));
        constructors.extendAndSet(SYMBOL, (position, picker, args, returnType) -> new StrCaseFunction(picker, args));
        constructors.extendAndSet(DATE, (position, picker, args, returnType) -> new DateCaseFunction(picker, args));
        constructors.extendAndSet(TIMESTAMP, (position, picker, args, returnType) -> new TimestampCaseFunction(picker, args, returnType));
        constructors.extendAndSet(BINARY, (position, picker, args, returnType) -> new BinCaseFunction(picker, args));
        constructors.extendAndSet(LONG128, (position, picker, args, returnType) -> new Long128CaseFunction(picker, args));
        constructors.extendAndSet(UUID, (position, picker, args, returnType) -> new UuidCaseFunction(picker, args));
        constructors.extendAndSet(IPv4, (position, picker, args, returnType) -> new IPv4CaseFunction(picker, args));
        constructors.extendAndSet(DECIMAL8, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(DECIMAL16, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(DECIMAL32, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(DECIMAL64, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(DECIMAL128, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(DECIMAL256, (position, picker, args, returnType) -> new DecimalCaseFunction(returnType, picker, args));
        constructors.extendAndSet(VARCHAR, (position, picker, args, returnType) -> new VarcharCaseFunction(picker, args));
        constructors.extendAndSet(INTERVAL, (position, picker, args, returnType) -> new IntervalCaseFunction(returnType, picker, args));
        constructors.setPos(NULL + 1);
    }
}
