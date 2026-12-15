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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.array.ArrayCreateFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.eq.EqBinaryFunctionFactory;
import io.questdb.griffin.engine.functions.eq.EqDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.BinarySequence;
import io.questdb.std.BitSet;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DoubleList;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256FromCharSequenceDecoder;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Uuid;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class SwitchFunctionFactory implements FunctionFactory {
    private static final IntMethod GET_BYTE = SwitchFunctionFactory::getByte;
    private static final IntMethod GET_CHAR = SwitchFunctionFactory::getChar;
    private static final LongMethod GET_DATE = SwitchFunctionFactory::getDate;
    private static final IntMethod GET_INT = SwitchFunctionFactory::getInt;
    private static final LongMethod GET_LONG = SwitchFunctionFactory::getLong;
    private static final IntMethod GET_SHORT = SwitchFunctionFactory::getShort;
    // what readBoundEqualityKey() reads a WHEN constant of an equality-keyed switch as
    private static final int EQUALITY_KEY_NULL = 0;
    private static final int EQUALITY_KEY_UNEQUAL = 1;
    private static final int EQUALITY_KEY_VALUE = 2;
    private static final FiberLocal<BoundArrayKeys> tlArrayKeys = new FiberLocal<>(BoundArrayKeys::new);
    private static final FiberLocal<ComparedInstant> tlComparedInstant = new FiberLocal<>(ComparedInstant::new);
    private static final FiberLocal<Decimal128> tlDecimal128Key = new FiberLocal<>(Decimal128::new);
    private static final FiberLocal<Decimal256> tlDecimalKey = new FiberLocal<>(Decimal256::new);
    private static final FiberLocal<DoubleKeyIndex> tlDoubleKeys = new FiberLocal<>(DoubleKeyIndex::new);
    private static final FiberLocal<Long256Impl> tlEqualityKeyBits = new FiberLocal<>(Long256Impl::new);
    private static final FiberLocal<WideKeyIndex> tlEqualityKeys = new FiberLocal<>(WideKeyIndex::new);
    private static final FiberLocal<StringSink> tlKeyError = new FiberLocal<>(StringSink::new);
    private static final FiberLocal<IntList> tlKeyPositions = new FiberLocal<>(IntList::new);
    private static final FiberLocal<LongHashSet> tlLongKeySet = new FiberLocal<>(() -> new LongHashSet(16, LongHashSet.DEFAULT_LOAD_FACTOR, -1L));
    private static final FiberLocal<LongList> tlLongKeys = new FiberLocal<>(LongList::new);
    private static final FiberLocal<ObjList<CharSequence>> tlStrKeyList = new FiberLocal<>(ObjList::new);
    private static final FiberLocal<CharSequenceHashSet> tlStrKeySet = new FiberLocal<>(CharSequenceHashSet::new);
    private static final FiberLocal<StringSink> tlStrKeySink = new FiberLocal<>(StringSink::new);

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "switch requires at least 2 arguments");
        }
        int n = args.size();
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0; i < n; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        final boolean isNullOperand = ColumnType.isNull(argTypes.getQuick(0));

        final long fold = foldValueTypes(argTypes);
        final long checkedFold = CaseCommon.checkBranchValueTypes(fold, argTypes, 2);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);
        final boolean hasElse = n % 2 == 0;
        if (hasElse) {
            n--;
            if (n == failureIndex) {
                throw CaseCommon.foldError(fold, argTypes.getQuick(n), argPositions.getQuick(n), "CASE values cannot be bind variables");
            }
        }

        final int keyType = keyTypeOfBound(args, n);
        final boolean isEqualityKeyed = isEqualityKeyed(keyType);
        final int lookupType = ColumnType.tagOf(keyType) == ColumnType.FLOAT ? ColumnType.DOUBLE : keyType;
        final boolean isOperandKnown = isNullOperand && n > 1;
        boolean hasNullKey = false;
        final LongList longKeys = tlLongKeys.get();
        final ObjList<CharSequence> strKeys = tlStrKeyList.get();
        final IntList keyPositions = tlKeyPositions.get();
        longKeys.clear();
        strKeys.clear();
        keyPositions.clear();

        final int keyPosition = argPositions.getQuick(0);
        for (int i = 1; i < n; i += 2) {
            final BoundExpression arg = args.getQuick(i);
            final int constantPosition = argPositions.getQuick(i);
            if (!arg.isConstant()) {
                throw SqlException.$(constantPosition, "constant expected");
            }
            if (isEqualityKeyed) {
                checkEqualityKey(arg.getDataType(), FunctionResolver.isUntypedEmptyArrayLiteral(arg), keyType, constantPosition);
                // over a NULL operand the switch converts the keys up to the first NULL one, see isNullKey()
                if (isOperandKnown && !hasNullKey && arg instanceof ConstantExpression constant) {
                    hasNullKey = readBoundEqualityKey(constant, keyType, constantPosition, tlEqualityKeyBits.get()) == EQUALITY_KEY_NULL;
                }
            } else if (isOperandKnown) {
                checkConvertibleKey(arg.getDataType(), keyType, constantPosition);
            } else {
                try {
                    if (!(arg instanceof ConstantExpression constant)) {
                        checkConvertibleKey(arg.getDataType(), keyType, constantPosition);
                        if (!isKeyType(keyType)) {
                            throw SqlException.$(keyPosition, "type ")
                                    .put(ColumnType.nameOf(keyType))
                                    .put(" is not supported in 'switch' type of 'case' statement");
                        }
                        throw SqlException.$(constantPosition, "constant expected");
                    }
                    recordBoundKey(keyType, lookupType, constant, constantPosition, keyPosition, longKeys, strKeys, keyPositions);
                } catch (SqlException | ImplicitCastException keyError) {
                    if (!isMemoizableType(keyType)) {
                        throw keyError;
                    }
                    final int keyErrorPosition = keyError.getPosition();
                    final StringSink keyErrorMessage = tlKeyError.get();
                    keyErrorMessage.clear();
                    keyErrorMessage.put(keyError.getFlyweightMessage());
                    validateBoundEqualityArm(keyType, arg, keyErrorPosition, keyErrorMessage, bindContext);
                }
            }

            if (i + 1 == failureIndex) {
                throw CaseCommon.foldError(fold, argTypes.getQuick(i + 1), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
            }
        }
        final int checkFailureIndex = CaseCommon.getFoldFailureIndex(checkedFold);
        if (checkFailureIndex >= 0) {
            throw CaseCommon.foldError(checkedFold, argTypes.getQuick(checkFailureIndex), argPositions.getQuick(checkFailureIndex), "CASE values cannot be bind variables");
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);

        for (int i = 2; i < n; i += 2) {
            CaseCommon.validateBoundCast(args.getQuick(i), argPositions.getQuick(i), returnType);
        }
        if (hasElse) {
            CaseCommon.validateBoundCast(args.getQuick(n), argPositions.getQuick(n), returnType);
        }

        if (isEqualityKeyed) {
            if (!isOperandKnown) {
                checkBoundEqualityKeys(args, argPositions, n, keyType);
            }
        } else if (!isOperandKnown) {
            checkDuplicateBranches(keyType, longKeys, strKeys, keyPositions);
        }
        if (ColumnType.isNull(returnType)) {
            return bindContext.nextConstant().ofNull(position);
        }
        CaseCommon.checkCaseConstructor(position, returnType);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        if (argTypes.size() < 2) {
            return ColumnType.UNDEFINED;
        }
        final long fold = CaseCommon.checkBranchValueTypes(foldValueTypes(argTypes), argTypes, 2);
        return CaseCommon.getFoldFailureIndex(fold) < 0 ? CaseCommon.getCaseFunctionType(CaseCommon.getFoldCommonType(fold)) : ColumnType.UNDEFINED;
    }

    @Override
    public String getSignature() {
        return "switch(V)";
    }

    /**
     * Marks the branches the switch discards, see {@link #newInstance}: the THEN value and its WHEN constant when no key
     * value equals the constant, and the ELSE of a BOOLEAN key that has both a TRUE and a FALSE branch. The keys read as
     * {@link #bindCall} reads them, so a WHEN constant no key value equals is the one the key lookup holds no key for, or
     * over an equality-keyed operand the one {@link #getEqualityKeyedFunction} leaves out. A switch over a NULL operand,
     * and one that compares a WHEN constant with =, keeps every branch.
     */
    @Override
    public boolean markDiscardedArguments(@Transient ObjList<BoundExpression> args, BitSet discarded) {
        if (args.size() < 3) {
            return false;
        }
        int n = args.size();
        final boolean hasElse = n % 2 == 0;
        if (hasElse) {
            n--;
        }
        final int keyType = boundKeyType(args.getQuick(0));
        if (ColumnType.isNull(keyType)) {
            return false;
        }
        if (isEqualityKeyed(keyType)) {
            return markUnequalKeys(args, n, keyType, discarded);
        }
        if (!isKeyType(keyType)) {
            return false;
        }
        final int lookupType = ColumnType.tagOf(keyType) == ColumnType.FLOAT ? ColumnType.DOUBLE : keyType;
        final LongList longKeys = tlLongKeys.get();
        final ObjList<CharSequence> strKeys = tlStrKeyList.get();
        final IntList keyPositions = tlKeyPositions.get();
        longKeys.clear();
        strKeys.clear();
        keyPositions.clear();
        discarded.clear();
        boolean hasDiscarded = false;
        for (int i = 1; i < n; i += 2) {
            if (!(args.getQuick(i) instanceof ConstantExpression constant)) {
                return false;
            }
            final int keyCount = keyPositions.size();
            try {
                recordBoundKey(keyType, lookupType, constant, i, 0, longKeys, strKeys, keyPositions);
            } catch (SqlException | ImplicitCastException e) {
                return false;
            }
            if (keyPositions.size() == keyCount) {
                discarded.set(i);
                discarded.set(i + 1);
                hasDiscarded = true;
            }
        }
        if (hasElse && ColumnType.tagOf(keyType) == ColumnType.BOOLEAN && longKeys.size() == 2) {
            discarded.set(n);
            hasDiscarded = true;
        }
        return hasDiscarded;
    }

    /**
     * Builds the switch with a resolver of its own for the = of its WHEN constants; {@link FunctionResolver} builds
     * it with {@link #newInstance(int, ObjList, IntList, CairoConfiguration, EqualityFactory, SqlExecutionContext)}.
     */
    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return newInstance(position, args, argPositions, configuration, new FunctionResolver(configuration, sqlExecutionContext.getCairoEngine().getFunctionFactoryCache()), sqlExecutionContext);
    }

    /**
     * Builds the switch. The key looks up the WHEN constants its type holds exactly; every other WHEN constant is
     * compared with the = of the key and the constant, in WHEN order, over the key evaluated once per row. When that
     * = does not resolve either, the switch reports the error of the key lookup. A switch over an equality-keyed
     * operand, see {@link #isEqualityKeyed}, converts each WHEN constant the way = does and looks the operand's value
     * up among them, see {@link #getEqualityKeyedFunction}.
     */
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            EqualityFactory equalityFactory,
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

        final IntList argTypes = ResultTypes.argTypes(args);
        final long fold = foldValueTypes(argTypes);
        final long checkedFold = CaseCommon.checkBranchValueTypes(fold, argTypes, 2);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);
        Function elseBranch;
        final int elseBranchPosition;
        if (n % 2 == 0) {
            elseBranch = args.getLast();
            elseBranchPosition = argPositions.getLast();
            n--;
            if (n == failureIndex) {
                throw CaseCommon.foldError(fold, elseBranch.getType(), elseBranchPosition, "CASE values cannot be bind variables");
            }
        } else {
            elseBranch = null;
            elseBranchPosition = -1;
        }

        // a NULL operand, as in 'CASE null WHEN 1', has no type: its keys take the type of the first non-NULL one
        final int keyType = keyTypeOf(args, n);
        final boolean isEqualityKeyed = isEqualityKeyed(keyType);
        // = compares a FLOAT at DOUBLE width, so a FLOAT operand looks its keys up as DOUBLE
        final int lookupType = ColumnType.tagOf(keyType) == ColumnType.FLOAT ? ColumnType.DOUBLE : keyType;
        final boolean isOperandKnown = isNullOperand && n > 1;
        int nullKeyIndex = -1;
        EqualityPicker equalities = null;
        for (int i = 1; i < n; i += 2) {
            final Function constant = args.getQuick(i);
            if (!constant.isConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant expected");
            }
            final int constantPosition = argPositions.getQuick(i);
            if (isEqualityKeyed) {
                checkEqualityKey(constant.getType(), ArrayConstant.isUntypedEmpty(constant), keyType, constantPosition);
                if (isOperandKnown && nullKeyIndex < 0 && isNullKey(constant, constantPosition, keyType, sqlExecutionContext)) {
                    nullKeyIndex = i;
                }
            } else if (isOperandKnown) {
                if (nullKeyIndex < 0 && constant.isNullConstant()) {
                    nullKeyIndex = i;
                }
                checkConvertibleKey(constant.getType(), keyType, constantPosition);
            } else {
                try {
                    args.setQuick(i, getKey(keyType, lookupType, constant, constantPosition, argPositions.getQuick(0), configuration, sqlExecutionContext));
                } catch (SqlException | ImplicitCastException keyError) {
                    if (equalities == null) {
                        final MemoizerFunction memo = MemoizerFunction.newInstance(keyFunction);
                        if (memo == null) {
                            throw keyError;
                        }
                        equalities = new EqualityPicker(memo);
                    }
                    // the = error may reuse the key error's flyweight
                    final int keyErrorPosition = keyError.getPosition();
                    final StringSink keyErrorMessage = tlKeyError.get();
                    keyErrorMessage.clear();
                    keyErrorMessage.put(keyError.getFlyweightMessage());
                    args.setQuick(i, null);
                    try {
                        args.setQuick(i, equalities.newArm(equalityFactory, constant, argPositions.getQuick(0), constantPosition, i, sqlExecutionContext));
                    } catch (SqlException | ImplicitCastException equalityError) {
                        throw SqlException.$(keyErrorPosition, keyErrorMessage);
                    }
                }
            }

            if (i + 1 == failureIndex) {
                throw CaseCommon.foldError(fold, args.getQuick(i + 1).getType(), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
            }
        }
        final int checkFailureIndex = CaseCommon.getFoldFailureIndex(checkedFold);
        if (checkFailureIndex >= 0) {
            throw CaseCommon.foldError(checkedFold, args.getQuick(checkFailureIndex).getType(), argPositions.getQuick(checkFailureIndex), "CASE values cannot be bind variables");
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);

        for (int i = 2; i < n; i += 2) {
            args.setQuick(
                    i,
                    CaseCommon.getCastFunction(
                            args.getQuick(i),
                            argPositions.getQuick(i),
                            returnType,
                            configuration,
                            sqlExecutionContext
                    )
            );
        }

        if (elseBranch != null) {
            elseBranch = CaseCommon.getCastFunction(
                    elseBranch,
                    elseBranchPosition,
                    returnType,
                    configuration,
                    sqlExecutionContext
            );
            args.setQuick(n, elseBranch);
        }

        if (isOperandKnown) {
            return getNullOperandFunction(args, position, n, nullKeyIndex, keyFunction, returnType, elseBranch);
        }
        final Function caseFunction;
        if (isEqualityKeyed) {
            caseFunction = getEqualityKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, sqlExecutionContext);
        } else if (equalities == null) {
            caseFunction = getKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch);
        } else {
            caseFunction = getEqualityFunction(args, argPositions, position, n, equalities, returnType, elseBranch);
        }
        // The keys left in args only picked the branch, and the CASE does not hold them, the = arms aside. Free them
        // once it exists: on an earlier error the caller frees them with the rest of args.
        for (int i = 1, when = 0; i < n; i += 2, when++) {
            if (equalities == null || !equalities.isArm(when)) {
                args.setQuick(i, Misc.free(args.getQuick(i)));
            }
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

    @Override
    public int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) throws SqlException {
        if (argPos == 0) {
            throw SqlException.$(sqlPos, "bind variable is not supported here, please use column instead");
        }
        throw SqlException.$(sqlPos, "CASE values cannot be bind variables");
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() < 2) {
            throw SqlException.$(position, "switch requires at least 2 arguments");
        }
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0, n = args.size(); i < n; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        final long fold = foldValueTypes(argTypes);
        final long checkedFold = CaseCommon.checkBranchValueTypes(fold, argTypes, 2);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);
        if (failureIndex >= 0) {
            throw CaseCommon.foldError(fold, argTypes.getQuick(failureIndex), argPositions.getQuick(failureIndex), "CASE values cannot be bind variables");
        }
        final int checkFailureIndex = CaseCommon.getFoldFailureIndex(checkedFold);
        if (checkFailureIndex >= 0) {
            throw CaseCommon.foldError(checkedFold, argTypes.getQuick(checkFailureIndex), argPositions.getQuick(checkFailureIndex), "CASE values cannot be bind variables");
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);
        CaseCommon.checkCaseConstructor(position, returnType);
        return CaseCommon.getCaseFunctionType(returnType);
    }

    /**
     * Adds to {@code keys} the key of the key type that an integer or temporal WHEN value matches, see
     * {@link #integralKey}, and returns false without adding one when no key value equals it, see
     * {@link #hasIntegralKey}.
     */
    private static boolean addIntegralKey(int keyType, int sourceType, long value, LongList keys) {
        if (!hasIntegralKey(keyType, sourceType, value)) {
            return false;
        }
        keys.add(integralKey(keyType, sourceType, value));
        return true;
    }

    /**
     * Whether a key value of the key type equals an integer or temporal WHEN value. None does for a narrowing that is
     * not exact, e.g. 1_000 for a BYTE key, a temporal value finer than the key, and a NULL for a BYTE or SHORT key,
     * which holds no NULL, as with =. A NULL matches the NULL of any other key type. Both the binder and
     * {@link #newInstance} read the keys by this rule, so the branches the binder marks discarded are those the switch
     * discards.
     */
    private static boolean hasIntegralKey(int keyType, int sourceType, long value) {
        return switch (ColumnType.tagOf(keyType)) {
            // LONG_NULL lies below both ranges
            case ColumnType.BYTE -> value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE;
            case ColumnType.SHORT -> value >= Short.MIN_VALUE && value <= Short.MAX_VALUE;
            case ColumnType.INT ->
                    value == Numbers.LONG_NULL || value > Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
            default ->
                    value == Numbers.LONG_NULL || !isTemporal(keyType) || !isTemporal(sourceType) || keyType == sourceType
                            || ComparedInstant.getDriver(keyType).isExactFrom(value, sourceType);
        };
    }

    /**
     * The key value of the key type that an integer or temporal WHEN value matches, given that one does, see
     * {@link #hasIntegralKey}: the value, the key type's NULL for a NULL, or a temporal value in the key's unit.
     */
    private static long integralKey(int keyType, int sourceType, long value) {
        if (value == Numbers.LONG_NULL) {
            return ColumnType.tagOf(keyType) == ColumnType.INT ? Numbers.INT_NULL : Numbers.LONG_NULL;
        }
        return isTemporal(keyType) && isTemporal(sourceType) && keyType != sourceType
                ? ComparedInstant.getDriver(keyType).ceilFrom(value, sourceType)
                : value;
    }

    private static void checkDuplicateBranches(
            int keyType,
            LongList longKeys,
            ObjList<CharSequence> strKeys,
            IntList keyPositions
    ) throws SqlException {
        switch (ColumnType.tagOf(keyType)) {
            case ColumnType.CHAR, ColumnType.INT, ColumnType.IPv4, ColumnType.BYTE, ColumnType.SHORT,
                 ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                final LongHashSet seen = tlLongKeySet.get();
                seen.clear();
                boolean hasMinusOne = false;
                for (int i = 0, n = longKeys.size(); i < n; i++) {
                    final long key = longKeys.getQuick(i);
                    if (key == -1L) {
                        if (hasMinusOne) {
                            throw SqlException.$(keyPositions.getQuick(i), "duplicate branch");
                        }
                        hasMinusOne = true;
                    } else if (!seen.add(key)) {
                        throw SqlException.$(keyPositions.getQuick(i), "duplicate branch");
                    }
                }
            }
            case ColumnType.FLOAT, ColumnType.DOUBLE -> {
                final DoubleKeyIndex keys = tlDoubleKeys.get();
                keys.clear();
                for (int i = 0, n = longKeys.size(); i < n; i++) {
                    if (keys.add(Double.longBitsToDouble(longKeys.getQuick(i))) > -1) {
                        throw SqlException.$(keyPositions.getQuick(i), "duplicate branch");
                    }
                }
            }
            case ColumnType.BOOLEAN -> {
                final int count = longKeys.size();
                if (count > 2) {
                    throw SqlException.$(keyPositions.getQuick(2), "too many branches");
                }
                if (count == 2 && longKeys.getQuick(0) == longKeys.getQuick(1)) {
                    throw SqlException.$(keyPositions.getQuick(1), "duplicate branch");
                }
            }
            case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> {
                final CharSequenceHashSet seen = tlStrKeySet.get();
                seen.clear();
                for (int i = 0, n = strKeys.size(); i < n; i++) {
                    if (!seen.add(strKeys.getQuick(i))) {
                        throw SqlException.$(keyPositions.getQuick(i), "duplicate branch");
                    }
                }
            }
            default -> {
                // Non-keyed types only reach here when all WHEN branches resolved as equality arms.
            }
        }
    }

    private static boolean isMemoizableType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.LONG, ColumnType.INT, ColumnType.TIMESTAMP, ColumnType.DOUBLE, ColumnType.SHORT,
                 ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.CHAR, ColumnType.DATE, ColumnType.FLOAT,
                 ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG256,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.ARRAY, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE,
                 ColumnType.SYMBOL,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.BINARY, ColumnType.LONG128, ColumnType.INTERVAL -> true;
            default -> false;
        };
    }

    private static int keyTypeOfBound(ObjList<BoundExpression> args, int n) {
        int type = boundKeyType(args.getQuick(0));
        for (int i = 1; i < n && ColumnType.isNull(type); i += 2) {
            type = boundKeyType(args.getQuick(i));
        }
        return type;
    }

    private static long readIntegralOrTemporalLong(ConstantExpression constant, int constantType) {
        return switch (ColumnType.tagOf(constantType)) {
            case ColumnType.NULL -> Numbers.LONG_NULL;
            case ColumnType.BYTE -> constant.getByteValue();
            case ColumnType.SHORT -> constant.getShortValue();
            case ColumnType.INT -> Numbers.intToLong(constant.getIntValue());
            default -> constant.getLongValue();
        };
    }

    private static void recordBoundKey(
            int keyType,
            int lookupType,
            ConstantExpression constant,
            int constantPosition,
            int keyPosition,
            LongList longKeys,
            ObjList<CharSequence> strKeys,
            IntList keyPositions
    ) throws SqlException {
        final int constantType = constant.getDataType();
        checkConvertibleKey(constantType, keyType, constantPosition);
        if (!isKeyType(keyType)) {
            throw SqlException.$(keyPosition, "type ")
                    .put(ColumnType.nameOf(keyType))
                    .put(" is not supported in 'switch' type of 'case' statement");
        }
        final short lookupTag = ColumnType.tagOf(lookupType);
        final short constTag = ColumnType.tagOf(constantType);
        if (lookupTag == ColumnType.BOOLEAN) {
            if (!ColumnType.isNull(constantType)) {
                longKeys.add(constant.getBooleanValue() ? 1L : 0L);
                keyPositions.add(constantPosition);
            }
            return;
        }
        if (isIntegral(lookupTag) || isTemporal(lookupType)) {
            if (ColumnType.isNull(constantType) || isIntegral(constTag) || isTemporal(constantType)) {
                recordIntegralKey(lookupType, constantType, readIntegralOrTemporalLong(constant, constantType), constantPosition, longKeys, keyPositions);
                return;
            }
            if (isTemporal(lookupType) && ColumnType.isVarcharOrString(constantType)) {
                final CharSequence text = constant.getText();
                final ComparedInstant instant = tlComparedInstant.get();
                try {
                    instant.ofText(ComparedInstant.getDriver(lookupType), text);
                } catch (NumericException e) {
                    throw ImplicitCastException.inconvertibleValue(text, constantType, lookupType).position(constantPosition);
                }
                recordIntegralKey(lookupType, instant.getType(), instant.getValue(), constantPosition, longKeys, keyPositions);
                return;
            }
            if ((lookupTag == ColumnType.BYTE || lookupTag == ColumnType.SHORT) && isText(constantType)) {
                if (constTag == ColumnType.CHAR ? constant.getCharValue() == 0 : constant.getText() == null) {
                    return;
                }
            }
            if (constTag == ColumnType.CHAR) {
                final char c = constant.getCharValue();
                final int v = c - '0';
                if (v > -1 && v < 10) {
                    longKeys.add(v);
                    keyPositions.add(constantPosition);
                    return;
                }
                throw ImplicitCastException.inconvertibleValue(c, ColumnType.CHAR, lookupType);
            }
            if (constTag == ColumnType.FLOAT && lookupTag == ColumnType.DATE) {
                final float f = constant.getFloatValue();
                longKeys.add(Numbers.isNull(f) || f > Long.MAX_VALUE || f < Long.MIN_VALUE ? Numbers.LONG_NULL : (long) f);
                keyPositions.add(constantPosition);
                return;
            }
            if (constTag == ColumnType.STRING || constTag == ColumnType.SYMBOL) {
                final CharSequence text = constant.getText();
                final long val = switch (lookupTag) {
                    case ColumnType.BYTE -> SqlUtil.implicitCastStrAsByte(text);
                    case ColumnType.SHORT -> SqlUtil.implicitCastStrAsShort(text);
                    case ColumnType.INT -> SqlUtil.implicitCastStrAsInt(text);
                    case ColumnType.LONG -> SqlUtil.implicitCastStrAsLong(text);
                    case ColumnType.DATE -> MillisTimestampDriver.INSTANCE.implicitCast(text);
                    case ColumnType.TIMESTAMP -> ColumnType.getTimestampDriver(lookupType).from(
                            NanosTimestampDriver.INSTANCE.implicitCast(text, ColumnType.SYMBOL),
                            ColumnType.TIMESTAMP_NANO
                    );
                    default -> throw ImplicitCastException.inconvertibleValue(text, constantType, lookupType);
                };
                longKeys.add(val);
                keyPositions.add(constantPosition);
                return;
            }
            if (constTag == ColumnType.VARCHAR || constTag == ColumnType.VARCHAR_SLICE) {
                final Utf8Sequence text = constant.getVarcharValue();
                final long val = switch (lookupTag) {
                    case ColumnType.BYTE -> SqlUtil.implicitCastVarcharAsByte(text);
                    case ColumnType.SHORT -> SqlUtil.implicitCastVarcharAsShort(text);
                    case ColumnType.INT -> SqlUtil.implicitCastVarcharAsInt(text);
                    case ColumnType.LONG -> SqlUtil.implicitCastVarcharAsLong(text);
                    default -> throw ImplicitCastException.inconvertibleValue(text, constantType, lookupType);
                };
                longKeys.add(val);
                keyPositions.add(constantPosition);
                return;
            }
            throw SqlException.inconvertibleTypes(constantPosition, constantType, ColumnType.nameOf(constantType), lookupType, ColumnType.nameOf(lookupType));
        }
        switch (lookupTag) {
            case ColumnType.IPv4 -> {
                final int ipv4 = switch (constTag) {
                    case ColumnType.NULL -> Numbers.IPv4_NULL;
                    case ColumnType.IPv4, ColumnType.INT -> constant.getIntValue();
                    case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> {
                        final Utf8Sequence value = constant.getVarcharValue();
                        if (value == null || value.size() == 0) {
                            yield Numbers.IPv4_NULL;
                        }
                        try {
                            yield Numbers.parseIPv4(value);
                        } catch (NumericException e) {
                            throw SqlException.$(constantPosition, "invalid IPv4 constant");
                        }
                    }
                    default -> {
                        final CharSequence value = constant.getText();
                        if (value == null || value.isEmpty()) {
                            yield Numbers.IPv4_NULL;
                        }
                        try {
                            yield Numbers.parseIPv4(value);
                        } catch (NumericException e) {
                            throw SqlException.$(constantPosition, "invalid IPv4 constant");
                        }
                    }
                };
                longKeys.add(ipv4);
                keyPositions.add(constantPosition);
            }
            case ColumnType.CHAR -> {
                final char c = switch (constTag) {
                    case ColumnType.NULL -> 0;
                    case ColumnType.CHAR -> constant.getCharValue();
                    case ColumnType.BYTE -> (char) constant.getByteValue();
                    case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE ->
                            SqlUtil.implicitCastVarcharAsChar(constant.getVarcharValue());
                    case ColumnType.SYMBOL -> {
                        final CharSequence s = constant.getText();
                        yield s == null || s.isEmpty() ? 0 : s.charAt(0);
                    }
                    default -> SqlUtil.implicitCastStrAsChar(constant.getText());
                };
                longKeys.add(c);
                keyPositions.add(constantPosition);
            }
            case ColumnType.DOUBLE -> {
                final double d = switch (constTag) {
                    case ColumnType.NULL -> Double.NaN;
                    case ColumnType.DOUBLE -> constant.getDoubleValue();
                    case ColumnType.FLOAT -> constant.getFloatValue();
                    case ColumnType.BYTE -> constant.getByteValue();
                    case ColumnType.SHORT -> constant.getShortValue();
                    case ColumnType.INT -> {
                        final int v = constant.getIntValue();
                        yield v == Numbers.INT_NULL ? Double.NaN : (double) v;
                    }
                    case ColumnType.LONG -> {
                        final long v = constant.getLongValue();
                        yield v == Numbers.LONG_NULL ? Double.NaN : (double) v;
                    }
                    case ColumnType.CHAR -> {
                        final char c = constant.getCharValue();
                        final int v = c - '0';
                        if (v > -1 && v < 10) {
                            yield v;
                        }
                        throw ImplicitCastException.inconvertibleValue(c, ColumnType.CHAR, ColumnType.DOUBLE);
                    }
                    case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE ->
                            SqlUtil.implicitCastVarcharAsDouble(constant.getVarcharValue());
                    default -> SqlUtil.implicitCastStrAsDouble(constant.getText());
                };
                longKeys.add(Double.doubleToRawLongBits(d));
                keyPositions.add(constantPosition);
            }
            default -> {
                final CharSequence s = switch (constTag) {
                    case ColumnType.NULL -> null;
                    case ColumnType.CHAR -> {
                        final char c = constant.getCharValue();
                        yield c == 0 ? null : String.valueOf(c);
                    }
                    case ColumnType.UUID -> {
                        final StringSink sink = tlStrKeySink.get();
                        sink.clear();
                        yield SqlUtil.implicitCastUuidAsStr(constant.getLong128Lo(), constant.getLong128Hi(), sink)
                                ? Chars.toString(sink)
                                : null;
                    }
                    default -> constant.getText();
                };
                strKeys.add(s);
                keyPositions.add(constantPosition);
            }
        }
    }

    private static void recordIntegralKey(
            int lookupType,
            int sourceType,
            long value,
            int constantPosition,
            LongList longKeys,
            IntList keyPositions
    ) {
        if (addIntegralKey(lookupType, sourceType, value, longKeys)) {
            keyPositions.add(constantPosition);
        }
    }

    private static void validateBoundEqualityArm(
            int keyType,
            BoundExpression arg,
            int keyErrorPosition,
            StringSink keyErrorMessage,
            BindCallContext bindContext
    ) throws SqlException {
        final int constantType = arg.getDataType();
        if (!bindContext.hasEqualityOverload(keyType, constantType)) {
            throw SqlException.$(keyErrorPosition, keyErrorMessage);
        }
        if (isTemporal(keyType) && ColumnType.isVarcharOrString(constantType)) {
            throw SqlException.$(keyErrorPosition, keyErrorMessage);
        }
        if (keyType == ColumnType.IPv4 && ColumnType.isVarcharOrString(constantType)) {
            throw SqlException.$(keyErrorPosition, keyErrorMessage);
        }
    }

    /**
     * Folds the ELSE value and then the THEN values, see {@link CaseCommon#foldValueType}.
     */
    private static long foldValueTypes(IntList argTypes) {
        int n = argTypes.size();
        long fold = CaseCommon.EMPTY_FOLD;
        if (n % 2 == 0) {
            n--;
            fold = CaseCommon.foldValueType(fold, argTypes.getQuick(n), n);
        }
        for (int i = 2; i < n; i += 2) {
            fold = CaseCommon.foldValueType(fold, argTypes.getQuick(i), i);
        }
        return fold;
    }

    private static void assignDoubleArrayType(Function array, SqlExecutionContext sqlExecutionContext) throws SqlException {
        array.assignType(doubleArrayTypeOf(array.getType()), sqlExecutionContext.getBindVariableService());
    }

    /**
     * The type = compares a bound operand or WHEN constant as: the type of the ARRAY[] literal is the DOUBLE array its
     * function takes once built, see {@link #assignDoubleArrayType}.
     */
    private static int boundKeyType(BoundExpression expression) {
        return FunctionResolver.isUntypedEmptyArrayLiteral(expression)
                ? doubleArrayTypeOf(expression.getDataType())
                : expression.getDataType();
    }

    /**
     * Reads the WHEN constants of a switch over an equality-keyed operand as the switch reads them, see
     * {@link #getEqualityKeyedFunction}, and reports what it reports: a key that fails to convert, and a key that =
     * finds equal to an earlier one. It reads a {@link ConstantExpression} and an ARRAY[] literal, see
     * {@link ArrayCreateFunctionFactory#readBoundValue}. The switch reports the first key equal to an earlier one, so
     * the keys read stop at a key that can equal another key without the keys read telling: at any other array, and
     * at the second BINARY that is not a ConstantExpression. The binder folds a NULL BINARY to a ConstantExpression,
     * so such a BINARY holds a value, which only another such BINARY can equal.
     */
    private static void checkBoundEqualityKeys(
            ObjList<BoundExpression> args,
            IntList argPositions,
            int n,
            int operandType
    ) throws SqlException {
        final WideKeyIndex keys = tlEqualityKeys.get();
        keys.clear();
        final BoundArrayKeys arrayKeys = tlArrayKeys.get();
        arrayKeys.clear();
        final Long256Impl bits = tlEqualityKeyBits.get();
        final boolean isArrayOperand = ColumnType.isArray(operandType);
        boolean hasBinaryValue = false;
        for (int i = 1; i < n; i += 2) {
            final BoundExpression key = args.getQuick(i);
            final boolean isDuplicate;
            if (key instanceof ConstantExpression constant) {
                isDuplicate = readBoundEqualityKey(constant, operandType, argPositions.getQuick(i), bits) != EQUALITY_KEY_UNEQUAL
                        && keys.add(bits.getLong0(), bits.getLong1(), bits.getLong2(), bits.getLong3()) > -1;
            } else if (isArrayOperand && EqDoubleArrayFunctionFactory.isAlwaysUnequal(operandType, boundKeyType(key))) {
                // the switch leaves the key out, see toOperandKey()
                continue;
            } else if (isArrayOperand && arrayKeys.read(key)) {
                isDuplicate = arrayKeys.add();
            } else if (ColumnType.tagOf(operandType) == ColumnType.BINARY && !hasBinaryValue) {
                hasBinaryValue = true;
                continue;
            } else {
                return;
            }
            if (isDuplicate) {
                throw SqlException.$(argPositions.getQuick(i), "duplicate branch");
            }
        }
    }

    private static void checkEqualityKey(int keyType, boolean isUntypedEmptyArray, int operandType, int position) throws SqlException {
        if (!isEqualityKey(keyType, isUntypedEmptyArray, operandType)) {
            throw SqlException.position(position)
                    .put("type mismatch [expected=").put(ColumnType.nameOf(operandType))
                    .put(", actual=").put(ColumnType.nameOf(keyType))
                    .put(']');
        }
    }

    // = types the ARRAY[] literal as a DOUBLE array of its own dimensionality
    private static int doubleArrayTypeOf(int arrayType) {
        return ColumnType.encodeArrayType(ColumnType.DOUBLE, ColumnType.decodeArrayDimensionality(arrayType));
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

    /**
     * The constant of the key's type the branch of an integer or temporal WHEN constant matches, or null when no
     * key value equals it: a narrowing that is not exact, e.g. 1_000 for a BYTE key, matches nothing, as with =.
     */
    private static Function getIntegralKey(int keyType, int constantType, long value) {
        if (!hasIntegralKey(keyType, constantType, value)) {
            return null;
        }
        final long keyValue = integralKey(keyType, constantType, value);
        return switch (ColumnType.tagOf(keyType)) {
            case ColumnType.BYTE -> ByteConstant.newInstance((byte) keyValue);
            case ColumnType.SHORT -> ShortConstant.newInstance((short) keyValue);
            case ColumnType.INT -> IntConstant.newInstance((int) keyValue);
            case ColumnType.LONG -> LongConstant.newInstance(keyValue);
            case ColumnType.DATE -> DateConstant.newInstance(keyValue);
            default -> TimestampConstant.newInstance(keyValue, keyType);
        };
    }

    /**
     * The constant the switch looks the key up by for a WHEN constant, or null when no key value equals the WHEN
     * constant. Integer and temporal constants convert exactly, as = compares them, and text for a temporal key reads by
     * the rule = reads it by, see {@link ComparedInstant#ofText}; a NULL matches no BOOLEAN, BYTE or SHORT key; any other constant takes the CASE value cast. The key is of
     * the lookup type, which differs from the key type only for a FLOAT key, looked up as DOUBLE. Throws the error of
     * the lookup when the key type has none or the constant does not convert to it.
     */
    private static Function getKey(
            int keyType,
            int lookupType,
            Function constant,
            int position,
            int keyPosition,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        checkConvertibleKey(constant.getType(), keyType, position);
        // before the conversion, which can close the constant that the = arm then compares with
        if (!isKeyType(keyType)) {
            throw SqlException.$(keyPosition, "type ")
                    .put(ColumnType.nameOf(keyType))
                    .put(" is not supported in 'switch' type of 'case' statement");
        }
        final Function key = convertKey(lookupType, constant, position, configuration, sqlExecutionContext);
        if (key != null) {
            readKey(lookupType, key);
        }
        return key;
    }

    private static void checkConvertibleKey(int constantType, int keyType, int position) throws SqlException {
        if (isInconvertibleKey(constantType, keyType)) {
            throw SqlException.position(position)
                    .put("type mismatch [expected=").put(ColumnType.nameOf(keyType))
                    .put(", actual=").put(ColumnType.nameOf(constantType))
                    .put(']');
        }
    }

    private static Function convertKey(
            int keyType,
            Function constant,
            int position,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int constantType = constant.getType();
        final short keyTag = ColumnType.tagOf(keyType);
        if (keyTag == ColumnType.BOOLEAN && ColumnType.isNull(constantType)) {
            Misc.free(constant);
            return null;
        }
        if (isIntegral(keyTag) || isTemporal(keyType)) {
            if (ColumnType.isNull(constantType) || isIntegral(ColumnType.tagOf(constantType)) || isTemporal(constantType)) {
                final Function key = getIntegralKey(keyType, constantType, ColumnType.isNull(constantType) ? Numbers.LONG_NULL : constant.getLong(null));
                Misc.free(constant);
                return key;
            }
            if (isTemporal(keyType) && ColumnType.isVarcharOrString(constantType)) {
                final CharSequence text = constant.getStrA(null);
                final ComparedInstant instant;
                try {
                    instant = new ComparedInstant().ofText(ComparedInstant.getDriver(keyType), text);
                } catch (NumericException e) {
                    throw ImplicitCastException.inconvertibleValue(text, constantType, keyType).position(position);
                }
                Misc.free(constant);
                return getIntegralKey(keyType, instant.getType(), instant.getValue());
            } else if ((keyTag == ColumnType.BYTE || keyTag == ColumnType.SHORT) && isText(constantType) && constant.getStrA(null) == null) {
                Misc.free(constant);
                return null;
            }
        }
        return CaseCommon.getCastFunction(constant, position, keyType, configuration, sqlExecutionContext);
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

    private static boolean isInconvertibleKey(int keyArgType, int keyType) {
        if (!ColumnType.isConvertibleFrom(keyArgType, keyType)) {
            return true;
        }
        if (ColumnType.isToSameOrWider(keyArgType, keyType) || keyType < ColumnType.BYTE || keyType > ColumnType.LONG) {
            return false;
        }
        // the getter of an integral key type does not narrow a value other than text, e.g. DOUBLE has no getInt()
        return !ColumnType.isStringyType(keyArgType) && keyArgType != ColumnType.CHAR && !CaseCommon.hasCastFactory(keyArgType, keyType);
    }

    private static boolean isIntegral(short tag) {
        return tag == ColumnType.BYTE || tag == ColumnType.SHORT || tag == ColumnType.INT || tag == ColumnType.LONG;
    }

    private static boolean isKeyType(int keyType) {
        return switch (ColumnType.tagOf(keyType)) {
            case ColumnType.CHAR, ColumnType.INT, ColumnType.IPv4, ColumnType.BYTE, ColumnType.SHORT, ColumnType.LONG,
                 ColumnType.FLOAT,
                 ColumnType.DOUBLE, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.BOOLEAN, ColumnType.STRING,
                 ColumnType.VARCHAR,
                 ColumnType.SYMBOL -> true;
            default -> false;
        };
    }

    private static boolean isTemporal(int type) {
        return type == ColumnType.DATE || ColumnType.isTimestamp(type);
    }

    private static boolean isText(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.CHAR, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> true;
            default -> false;
        };
    }

    private static void readKey(int keyType, Function key) {
        switch (ColumnType.tagOf(keyType)) {
            case ColumnType.CHAR -> key.getChar(null);
            case ColumnType.INT, ColumnType.IPv4 -> key.getInt(null);
            case ColumnType.BYTE -> key.getByte(null);
            case ColumnType.SHORT -> key.getShort(null);
            case ColumnType.LONG -> key.getLong(null);
            case ColumnType.DOUBLE -> key.getDouble(null);
            case ColumnType.DATE -> key.getDate(null);
            case ColumnType.TIMESTAMP -> key.getTimestamp(null);
            case ColumnType.BOOLEAN -> key.getBool(null);
            default -> key.getStrA(null);
        }
    }

    /**
     * Whether = compares the WHEN constant with a value of the operand's type as a value of that type.
     *
     * @param isUntypedEmptyArray whether the constant is the ARRAY[] literal, which = types as a DOUBLE array
     */
    private static boolean isEqualityKey(int keyType, boolean isUntypedEmptyArray, int operandType) {
        if (ColumnType.isNull(keyType)) {
            return true;
        }
        return switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID, ColumnType.LONG256 -> keyType == operandType || isText(keyType);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    ColumnType.isGeoHash(keyType) || isText(keyType);
            case ColumnType.INTERVAL -> ColumnType.tagOf(keyType) == ColumnType.INTERVAL;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> DecimalUtil.getImplicitCastType(keyType) != 0;
            // = compares a DOUBLE array with a DOUBLE array, or with the ARRAY[] literal it types as one
            case ColumnType.ARRAY -> ColumnType.isArray(keyType)
                    && (ColumnType.decodeArrayElementType(keyType) == ColumnType.DOUBLE || isUntypedEmptyArray);
            default -> keyType == operandType;
        };
    }

    /**
     * The operand types that the switch matches as = does, by converting each WHEN constant the way = does and looking
     * the operand's value up among them, see {@link #getEqualityKeyedFunction}.
     */
    private static boolean isEqualityKeyed(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.UUID, ColumnType.LONG128, ColumnType.LONG256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.INTERVAL,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.BINARY -> true;
            // = compares DOUBLE arrays only
            case ColumnType.ARRAY -> ColumnType.decodeArrayElementType(type) == ColumnType.DOUBLE;
            default -> false;
        };
    }

    /**
     * Whether = finds the WHEN constant equal to the NULL of the operand's type: the constant is NULL, or converts to
     * NULL as NULL::char does for a UUID and '' for a GEOHASH.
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

    /**
     * Whether the bits {@link #readBoundEqualityKey} reads a WHEN constant as are those of the NULL of the operand's
     * type.
     */
    private static boolean isNullKeyBits(int operandType, Long256Impl bits) {
        return switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID, ColumnType.LONG128, ColumnType.INTERVAL ->
                    bits.getLong0() == Numbers.LONG_NULL && bits.getLong1() == Numbers.LONG_NULL;
            case ColumnType.LONG256 -> Long256Impl.NULL_LONG256.equals(bits);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    bits.getLong0() == GeoHashes.NULL;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    Decimal256.isNull(bits.getLong0(), bits.getLong1(), bits.getLong2(), bits.getLong3());
            // the only constant of an array or BINARY operand is NULL, see readBoundEqualityKey()
            default -> true;
        };
    }

    /**
     * The type the keys are read as: the operand's, or for a NULL operand the first non-NULL key's.
     */
    private static int keyTypeOf(ObjList<Function> args, int n) {
        int type = args.getQuick(0).getType();
        for (int i = 1; i < n && ColumnType.isNull(type); i += 2) {
            final Function key = args.getQuick(i);
            type = ArrayConstant.isUntypedEmpty(key) ? doubleArrayTypeOf(key.getType()) : key.getType();
        }
        return type;
    }

    /**
     * Loads a WHEN constant of a DECIMAL operand into {@code sink} as {@link DecimalUtil#load} loads the constant
     * function the switch is built with.
     */
    private static void loadBoundDecimalKey(ConstantExpression key, Decimal256 sink, Decimal128 decimal128) {
        final int keyType = key.getDataType();
        if (key.isNull()) {
            sink.ofNull();
            return;
        }
        switch (ColumnType.tagOf(keyType)) {
            case ColumnType.DECIMAL8 -> sink.ofLong((byte) key.getLongValue(), ColumnType.getDecimalScale(keyType));
            case ColumnType.DECIMAL16 -> sink.ofLong((short) key.getLongValue(), ColumnType.getDecimalScale(keyType));
            case ColumnType.DECIMAL32 -> sink.ofLong((int) key.getLongValue(), ColumnType.getDecimalScale(keyType));
            case ColumnType.DECIMAL64 -> sink.ofLong(key.getLongValue(), ColumnType.getDecimalScale(keyType));
            case ColumnType.DECIMAL128 -> {
                decimal128.of(key.getDecimalLh(), key.getLongValue(), ColumnType.getDecimalScale(keyType));
                sink.of(decimal128, ColumnType.getDecimalScale(keyType));
            }
            case ColumnType.DECIMAL256 ->
                    sink.of(key.getDecimalHh(), key.getDecimalHl(), key.getDecimalLh(), key.getLongValue(), ColumnType.getDecimalScale(keyType));
            case ColumnType.INT -> sink.ofLong(key.getIntValue(), 0);
            // BYTE, SHORT and LONG, see isEqualityKey()
            default -> sink.ofLong(key.getLongValue(), 0);
        }
    }

    /**
     * Loads a WHEN constant of a DECIMAL operand at the operand's scale, where equal decimals have equal bits.
     *
     * @return false when no value of the operand's type equals the constant: it has more fractional digits than the
     * operand's scale, or more digits than the operand's precision
     */
    private static boolean loadDecimalKey(Function key, int operandType, Decimal256 sink, Decimal128 decimal128) {
        DecimalUtil.load(sink, decimal128, key, null);
        return rescaleDecimalKey(sink, operandType);
    }

    /**
     * Marks the branches of the WHEN constants of a switch over an equality-keyed operand that = finds unequal to every
     * value of the operand's type, which {@link #getEqualityKeyedFunction} leaves out. The constants read as
     * {@link #bindCall} reads them; when one of them does not, the binder rejects the call and nothing is marked.
     */
    private static boolean markUnequalKeys(ObjList<BoundExpression> args, int n, int operandType, BitSet discarded) {
        discarded.clear();
        boolean hasDiscarded = false;
        final Long256Impl bits = tlEqualityKeyBits.get();
        for (int i = 1; i < n; i += 2) {
            final BoundExpression key = args.getQuick(i);
            final int keyType = boundKeyType(key);
            if (!isEqualityKey(key.getDataType(), FunctionResolver.isUntypedEmptyArrayLiteral(key), operandType)) {
                return false;
            }
            final boolean isUnequal;
            if (key instanceof ConstantExpression constant) {
                try {
                    isUnequal = readBoundEqualityKey(constant, operandType, 0, bits) == EQUALITY_KEY_UNEQUAL;
                } catch (SqlException | ImplicitCastException e) {
                    return false;
                }
            } else {
                // the binder folds a constant to a ConstantExpression unless it is an array, BINARY or a value no
                // constant function holds, and toOperandKey() finds only an array unequal by its type alone
                isUnequal = ColumnType.isArray(operandType) && EqDoubleArrayFunctionFactory.isAlwaysUnequal(operandType, keyType);
            }
            if (isUnequal) {
                discarded.set(i);
                discarded.set(i + 1);
                hasDiscarded = true;
            }
        }
        return hasDiscarded;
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
            // equal arrays need not have equal bits: = compares their DOUBLE elements with a tolerance
            case ColumnType.ARRAY -> new LinearKeyFinder<>(Function::getArray, ArrayView::arrayEquals);
            case ColumnType.BINARY -> new LinearKeyFinder<>(Function::getBin, EqBinaryFunctionFactory::isEqual);
            default -> throw new AssertionError("not an equality-keyed type: " + ColumnType.nameOf(operandType));
        };
    }

    /**
     * Reads a WHEN constant of a switch over an equality-keyed operand as {@link #toOperandKey} converts it, and puts
     * into {@code bits} what tells it from the other keys: the bits {@link #newKeyFinder} looks the converted key up by,
     * or for a DECIMAL the key at the operand's scale.
     *
     * @return {@link #EQUALITY_KEY_UNEQUAL} when = finds the constant unequal to every value of the operand's type,
     * else {@link #EQUALITY_KEY_NULL} or {@link #EQUALITY_KEY_VALUE}, as the converted key is NULL or not
     */
    private static int readBoundEqualityKey(ConstantExpression key, int operandType, int keyPosition, Long256Impl bits) throws SqlException {
        final int keyType = key.getDataType();
        final boolean isNullLiteral = ColumnType.isNull(keyType);
        switch (ColumnType.tagOf(operandType)) {
            case ColumnType.UUID, ColumnType.LONG128 -> {
                if (isNullLiteral) {
                    bits.setAll(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
                } else if (keyType == operandType) {
                    bits.setAll(key.getLong128Lo(), key.getLong128Hi(), 0, 0);
                } else {
                    final CharSequence value = key.getStr();
                    if (value == null) {
                        bits.setAll(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
                    } else {
                        try {
                            Uuid.checkDashesAndLength(value);
                            bits.setAll(Uuid.parseLo(value), Uuid.parseHi(value), 0, 0);
                        } catch (NumericException e) {
                            return EQUALITY_KEY_UNEQUAL;
                        }
                    }
                }
            }
            case ColumnType.LONG256 -> {
                if (keyType == operandType) {
                    bits.copyFrom(key.getLong256Value());
                } else {
                    final CharSequence value = isNullLiteral ? null : key.getStr();
                    if (value == null) {
                        bits.copyFrom(Long256Impl.NULL_LONG256);
                    } else {
                        // = reads the digits after the '0x' prefix
                        Long256FromCharSequenceDecoder.decode(value, 2, value.length(), bits::setAll);
                    }
                }
            }
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> {
                if (isNullLiteral) {
                    bits.setAll(GeoHashes.NULL, 0, 0, 0);
                } else if (ColumnType.isGeoHash(keyType)) {
                    if (keyType != operandType && !key.isNull()) {
                        // a geohash of another precision equals no value, unless both are NULL
                        return EQUALITY_KEY_UNEQUAL;
                    }
                    bits.setAll(key.isNull() ? GeoHashes.NULL : key.getLongValue(), 0, 0, 0);
                } else {
                    bits.setAll(CastStrToGeoHashFunctionFactory.parseGeoHash(key.getStr(), keyPosition, ColumnType.getGeoHashBits(operandType)), 0, 0, 0);
                }
            }
            case ColumnType.INTERVAL -> {
                if (isNullLiteral) {
                    bits.setAll(Numbers.LONG_NULL, Numbers.LONG_NULL, 0, 0);
                } else if (keyType == operandType) {
                    bits.setAll(key.getLongValue(), key.getIntervalHi(), 0, 0);
                } else {
                    // an INTERVAL of another type equals no value
                    return EQUALITY_KEY_UNEQUAL;
                }
            }
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> {
                final Decimal256 decimal = tlDecimalKey.get();
                loadBoundDecimalKey(key, decimal, tlDecimal128Key.get());
                if (!rescaleDecimalKey(decimal, operandType)) {
                    return EQUALITY_KEY_UNEQUAL;
                }
                bits.setAll(decimal.getHh(), decimal.getHl(), decimal.getLh(), decimal.getLl());
            }
            default -> {
                // an array or BINARY constant that the binder holds as a ConstantExpression is NULL
                assert key.isNull();
                bits.setAll(0, 0, 0, 0);
            }
        }
        return isNullKeyBits(operandType, bits) ? EQUALITY_KEY_NULL : EQUALITY_KEY_VALUE;
    }

    /**
     * Rescales a decimal WHEN constant to the operand's scale, where equal decimals have equal bits.
     *
     * @return false when no value of the operand's type equals the constant: it has more fractional digits than the
     * operand's scale, or more digits than the operand's precision
     */
    private static boolean rescaleDecimalKey(Decimal256 decimal, int operandType) {
        try {
            decimal.rescale(ColumnType.getDecimalScale(operandType));
        } catch (NumericException e) {
            return false;
        }
        return decimal.comparePrecision(ColumnType.getDecimalPrecision(operandType));
    }

    /**
     * Converts a WHEN constant to the operand's type as = does to compare the two.
     *
     * @return the constant, when it is NULL, has the operand's type or is an array that = compares with the operand;
     * else a constant of the operand's type; or null when = finds the constant unequal to every value of the operand's
     * type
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
                // = reads the digits after the '0x' prefix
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
                // an operand whose dimensionality is not known until a bind variable is bound, as in 'a + $1',
                // compares with the key at run time
                return EqDoubleArrayFunctionFactory.isAlwaysUnequal(operandType, key.getType()) ? null : key;
            default:
                // an INTERVAL of another type equals no value
                return null;
        }
    }

    private static void removeBranch(ObjList<Function> args, int keyIndex) {
        args.setQuick(keyIndex + 1, Misc.free(args.getQuick(keyIndex + 1)));
    }

    /**
     * Returns a key that none of the branches has, for the int and long hash maps to mark their empty slots with. A
     * map reads a slot holding that key as empty, so a branch with the key would never match.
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
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    /**
     * The switch over a FLOAT or DOUBLE key, which matches as = does, see {@link DoubleKeyIndex}: a WHEN constant that =
     * finds equal to an earlier one is a duplicate branch.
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
            final Function fun = args.getQuick(i);
            if (fun == null) {
                removeBranch(args, i);
                continue;
            }
            if (keys.add(getDouble(fun, null)) > -1) {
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
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    private Function getElseFunction(int valueType, Function elseBranch) {
        return elseBranch != null ? elseBranch : Constants.getNullConstant(valueType);
    }

    /**
     * The switch over WHEN constants some of which the key lookup does not hold. A switch of the WHEN ordinals over
     * the memoizer looks up the constants the key type holds.
     */
    private Function getEqualityFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            EqualityPicker picker,
            int valueType,
            Function elseBranch
    ) throws SqlException {
        final int whenCount = n / 2;
        final ObjList<Function> ordinalArgs = new ObjList<>();
        final IntList ordinalPositions = new IntList();
        ordinalArgs.add(picker.memo);
        ordinalPositions.add(argPositions.getQuick(0));
        for (int i = 1, when = 0; i < n; i += 2, when++) {
            picker.whens.add(args.getQuick(i));
            picker.values.add(args.getQuick(i + 1));
            if (!picker.isArm(when)) {
                ordinalArgs.add(args.getQuick(i));
                ordinalArgs.add(IntConstant.newInstance(when));
                ordinalPositions.add(argPositions.getQuick(i));
                ordinalPositions.add(argPositions.getQuick(i + 1));
            }
        }
        final Function elseB = getElseFunction(valueType, elseBranch);
        if (ordinalArgs.size() > 1) {
            final Function elseOrdinal = IntConstant.newInstance(whenCount);
            ordinalArgs.add(elseOrdinal);
            ordinalPositions.add(position);
            final Function ordinals = getKeyedFunction(ordinalArgs, ordinalPositions, position, ordinalArgs.size() - 1, picker.memo, ColumnType.INT, elseOrdinal);
            picker.of(ordinals, ordinals, elseB);
        } else {
            picker.of(IntConstant.newInstance(whenCount), picker.memo, elseB);
        }
        final ObjList<Function> argsToPoke = new ObjList<>(1);
        argsToPoke.add(picker);
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    /**
     * Matches the operand as = does: the branch of the first WHEN constant that = finds equal to the operand's value is
     * picked. Each constant is converted to the operand's type as = does, see {@link #toOperandKey}, and a constant
     * that = finds unequal to every value has no branch.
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
        final EqualityKeyedPicker picker = new EqualityKeyedPicker(keyFunction, finder, keys, branches, elseB);
        final ObjList<Function> argsToPoke = new ObjList<>();
        argsToPoke.addAll(branches);
        argsToPoke.add(elseB);
        // the picker holds the operand
        argsToPoke.add(picker);
        final Function caseFunction;
        try {
            caseFunction = CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
        } catch (Throwable th) {
            // the caller frees the operand with the rest of args
            Misc.freeObjList(keys);
            throw th;
        }
        // The branch of a constant that no value equals is never picked, and the CASE does not hold it. Free it once
        // the CASE exists: on an earlier error the caller frees it with args.
        Misc.freeObjList(unreachableBranches);
        return caseFunction;
    }

    /**
     * The switch over a BOOLEAN key, which has at most a TRUE and a FALSE branch; a WHEN null branch matches no row.
     */
    private Function getIfElseFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int returnType,
            Function elseBranch
    ) throws SqlException {
        int first = -1;
        int second = -1;
        for (int i = 1; i < n; i += 2) {
            if (args.getQuick(i) == null) {
                removeBranch(args, i);
            } else if (first < 0) {
                first = i;
            } else if (second < 0) {
                second = i;
            } else {
                throw SqlException.$(argPositions.getQuick(i), "too many branches");
            }
        }

        final CaseFunctionPicker picker;
        final ObjList<Function> argsToPoke = new ObjList<>();
        argsToPoke.add(keyFunction);
        if (second > 0) {
            final boolean a = args.getQuick(first).getBool(null);
            final Function branchA = args.getQuick(first + 1);
            final boolean b = args.getQuick(second).getBool(null);
            final Function branchB = args.getQuick(second + 1);

            if (a == b) {
                throw SqlException.$(argPositions.getQuick(second), "duplicate branch");
            }

            if (a) {
                picker = record -> keyFunction.getBool(record) ? branchA : branchB;
            } else {
                picker = record -> keyFunction.getBool(record) ? branchB : branchA;
            }

            argsToPoke.add(branchA);
            argsToPoke.add(branchB);
            if (elseBranch != null) {
                args.setQuick(args.size() - 1, null);
                Misc.free(elseBranch);
            }
        } else {
            final Function elseB = getElseFunction(returnType, elseBranch);
            argsToPoke.add(elseB);
            if (first > 0) {
                final boolean value = args.getQuick(first).getBool(null);
                final Function branch = args.getQuick(first + 1);
                if (value) {
                    picker = record -> keyFunction.getBool(record) ? branch : elseB;
                } else {
                    picker = record -> keyFunction.getBool(record) ? elseB : branch;
                }
                argsToPoke.add(branch);
            } else {
                picker = record -> elseB;
            }
        }
        return CaseCommon.getCaseFunction(position, returnType, picker, argsToPoke);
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
            final Function fun = args.getQuick(i);
            if (fun != null) {
                keys.add(intMethod.getKey(fun, null));
            }
        }
        final IntObjHashMap<Function> map = new IntObjHashMap<>(8, 0.5, (int) unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1, k = 0; i < n; i += 2) {
            if (args.getQuick(i) == null) {
                removeBranch(args, i);
                continue;
            }
            final int key = (int) keys.getQuick(k++);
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

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    private Function getKeyedFunction(
            ObjList<Function> args,
            IntList argPositions,
            int position,
            int n,
            Function keyFunction,
            int returnType,
            Function elseBranch
    ) throws SqlException {
        return switch (ColumnType.tagOf(keyFunction.getType())) {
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
                    getTimestampKeyedFunction(args, argPositions, position, n, keyFunction, returnType, elseBranch, keyFunction.getType());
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
                    .put(ColumnType.nameOf(keyFunction.getType()))
                    .put(" is not supported in 'switch' type of 'case' statement");
        };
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
            final Function fun = args.getQuick(i);
            if (fun != null) {
                keys.add(longMethod.getKey(fun, null));
            }
        }
        final LongObjHashMap<Function> map = new LongObjHashMap<>(8, 0.5, unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1, k = 0; i < n; i += 2) {
            if (args.getQuick(i) == null) {
                removeBranch(args, i);
                continue;
            }
            final long key = keys.getQuick(k++);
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

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    /**
     * The switch over a NULL operand, which matches only a NULL key, as {@code null = null} does, so its branch is known
     * now. Reading the operand as the key type would match a key that shares the NULL's bits, such as IPv4 128.0.0.0,
     * false or 0.
     */
    private Function getNullOperandFunction(
            ObjList<Function> args,
            int position,
            int n,
            int nullKeyIndex,
            Function keyFunction,
            int returnType,
            Function elseBranch
    ) throws SqlException {
        final Function elseB = getElseFunction(returnType, elseBranch);
        final Function branch = nullKeyIndex > 0 ? args.getQuick(nullKeyIndex + 1) : elseB;
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 2; i < n; i += 2) {
            argsToPoke.add(args.getQuick(i));
        }
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        final Function caseFunction = CaseCommon.getCaseFunction(position, returnType, record -> branch, argsToPoke);
        // The keys only picked the branch, and the CASE does not hold them. Free them once it exists: on an earlier
        // error the caller frees them with the rest of args.
        for (int i = 1; i < n; i += 2) {
            args.setQuick(i, Misc.free(args.getQuick(i)));
        }
        return caseFunction;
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
            if (fun != null) {
                keys.add(driver.from(fun.getTimestamp(null), ColumnType.getTimestampType(fun.getType())));
            }
        }
        final LongObjHashMap<Function> map = new LongObjHashMap<>(8, 0.5, unusedKey(keys));
        final ObjList<Function> argsToPoke = new ObjList<>();
        for (int i = 1, k = 0; i < n; i += 2) {
            if (args.getQuick(i) == null) {
                removeBranch(args, i);
                continue;
            }
            final long key = keys.getQuick(k++);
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

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke);
    }

    @FunctionalInterface
    private interface IntMethod {
        int getKey(Function function, Record record);
    }

    /**
     * Finds the first of the WHEN constants of a switch that = finds equal to the operand's value.
     */
    private interface KeyFinder {

        /**
         * Appends a key: NULL or a constant of the operand's type.
         *
         * @return the index of the first earlier key that = finds equal to the key, or -1 when there is none
         */
        int add(Function key);

        /**
         * Returns the index of the first key that = finds equal to the operand's value, or -1 when there is none.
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
     * The values of the array WHEN constants {@link #checkBoundEqualityKeys} reads, which it compares as
     * {@link ArrayView#arrayEquals} compares the arrays the switch holds: two arrays are equal when they have the same
     * shape and {@link Numbers#equals(double, double)} finds their elements pairwise equal.
     */
    private static class BoundArrayKeys implements Mutable {
        private final IntList elementStarts = new IntList();
        private final DoubleList elements = new DoubleList();
        private final DoubleList keyElements = new DoubleList();
        private final IntList keyShape = new IntList();
        private final IntList shapeStarts = new IntList();
        private final IntList shapes = new IntList();

        @Override
        public void clear() {
            elementStarts.clear();
            elements.clear();
            keyElements.clear();
            keyShape.clear();
            shapeStarts.clear();
            shapes.clear();
        }

        /**
         * Adds the value {@link #read} read last; returns whether it equals a value added before.
         */
        boolean add() {
            for (int i = 0, n = shapeStarts.size(); i < n; i++) {
                if (isEqual(i)) {
                    return true;
                }
            }
            shapeStarts.add(shapes.size());
            shapes.addAll(keyShape);
            elementStarts.add(elements.size());
            for (int i = 0, n = keyElements.size(); i < n; i++) {
                elements.add(keyElements.getQuick(i));
            }
            return false;
        }

        /**
         * Reads the value of a WHEN constant; returns false when its bound form does not tell the value.
         */
        boolean read(BoundExpression key) {
            return ArrayCreateFunctionFactory.readBoundValue(key, keyShape, keyElements);
        }

        private boolean isEqual(int index) {
            final int shapeStart = shapeStarts.getQuick(index);
            final int shapeEnd = index + 1 < shapeStarts.size() ? shapeStarts.getQuick(index + 1) : shapes.size();
            final int dims = keyShape.size();
            if (shapeEnd - shapeStart != dims) {
                return false;
            }
            for (int d = 0; d < dims; d++) {
                if (shapes.getQuick(shapeStart + d) != keyShape.getQuick(d)) {
                    return false;
                }
            }
            // arrays of the same shape hold as many elements
            final int elementStart = elementStarts.getQuick(index);
            for (int i = 0, n = keyElements.size(); i < n; i++) {
                if (!Numbers.equals(elements.getQuick(elementStart + i), keyElements.getQuick(i))) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * Picks the branch of the first WHEN constant that = finds equal to the operand's value. A function of the
     * operand, which the CASE holds among its args in the operand's place: the keys are constants, so the CASE is
     * constant, runtime constant or thread-safe as the operand is, unless reading the operand needs state of the
     * picker's own. The CASE frees the keys with it.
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
     * Compares the operand's value with each key in turn, for a type whose equal values need not have equal bits.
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
    private static class SymbolSwitchConstIntFunction extends IntFunction implements UnaryFunction {
        // Raw int widening would turn INT_NULL into a value instead of a wider NULL.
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
        public Function getArg() {
            return keyFunction;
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

    /**
     * Constructs the = of two operands, as the parser resolves {@code left = right}. Operand ownership is
     * transferred to the returned function on success, or released on failure.
     */
    @FunctionalInterface
    public interface EqualityFactory {
        Function createEquality(Function left, int leftPosition, Function right, int rightPosition, SqlExecutionContext executionContext) throws SqlException;
    }

    /**
     * Picks the branch of the first WHEN, in WHEN order, whose = holds for the key or whose constant the key looks
     * up, the key read once per pick through the memoizer the switch owns. Owns the functions of the switch, which
     * it plans as {@code switch(key, when, value, ..., else)} with each = arm as its equality.
     */
    private static final class EqualityPicker extends IntFunction implements CaseFunctionPicker, MultiArgFunction {
        private final ObjList<Function> args = new ObjList<>();
        private final IntList armWhens = new IntList();
        private final ObjList<Function> arms = new ObjList<>();
        private final MemoizerFunction memo;
        private final ObjList<Function> values = new ObjList<>();
        // the key constant, the = arm or, for a constant no key value equals, null, of each WHEN
        private final ObjList<Function> whens = new ObjList<>();
        private Function elseFunction;
        private Function ordinals;

        private EqualityPicker(MemoizerFunction memo) {
            this.memo = memo;
        }

        @Override
        public ObjList<Function> args() {
            return args;
        }

        @Override
        public int getInt(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @NotNull Function pick(Record record) {
            memo.clearMemo();
            final int keyed = ordinals.getInt(record);
            for (int i = 0, n = arms.size(); i < n; i++) {
                final int when = armWhens.getQuick(i);
                if (when > keyed) {
                    break;
                }
                if (arms.getQuick(i).getBool(record)) {
                    return values.getQuick(when);
                }
            }
            return keyed < values.size() ? values.getQuick(keyed) : elseFunction;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("switch(").val(memo.getArg());
            for (int i = 0, n = whens.size(); i < n; i++) {
                final Function when = whens.getQuick(i);
                if (when != null) {
                    sink.val(',').val(when).val(',').val(values.getQuick(i));
                }
            }
            sink.val(',').val(elseFunction).val(')');
        }

        private boolean isArm(int when) {
            return armWhens.contains(when);
        }

        private Function newArm(
                EqualityFactory equalityFactory,
                Function constant,
                int keyPosition,
                int constantPosition,
                int argIndex,
                SqlExecutionContext executionContext
        ) throws SqlException {
            final Function key = ColumnType.isSymbol(memo.getType()) ? new SymbolKeyView((SymbolFunction) memo) : new KeyView(memo);
            final Function arm = equalityFactory.createEquality(key, keyPosition, constant, constantPosition, executionContext);
            arms.add(arm);
            armWhens.add((argIndex - 1) / 2);
            return arm;
        }

        /**
         * Takes ownership of the values, the ELSE, the key and the = arms.
         *
         * @param ordinals the WHEN ordinal of the constant the key looks up, or the WHEN count when it looks up none
         * @param keyOwner the function that owns the memoizer: the key lookup, or the memoizer when there is none
         */
        private void of(Function ordinals, Function keyOwner, Function elseFunction) {
            this.ordinals = ordinals;
            this.elseFunction = elseFunction;
            args.addAll(values);
            args.add(elseFunction);
            args.add(keyOwner);
            args.addAll(arms);
        }
    }

    /**
     * The key of a switch read through the switch's memoizer, which owns, initializes and closes it.
     */
    private static final class KeyView implements Function {
        private final MemoizerFunction memo;

        private KeyView(MemoizerFunction memo) {
            this.memo = memo;
        }

        @Override
        public ArrayView getArray(Record rec) {
            return memo.getArray(rec);
        }

        @Override
        public BinarySequence getBin(Record rec) {
            return memo.getBin(rec);
        }

        @Override
        public long getBinLen(Record rec) {
            return memo.getBinLen(rec);
        }

        @Override
        public boolean getBool(Record rec) {
            return memo.getBool(rec);
        }

        @Override
        public byte getByte(Record rec) {
            return memo.getByte(rec);
        }

        @Override
        public char getChar(Record rec) {
            return memo.getChar(rec);
        }

        @Override
        public long getDate(Record rec) {
            return memo.getDate(rec);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            memo.getDecimal128(rec, sink);
        }

        @Override
        public short getDecimal16(Record rec) {
            return memo.getDecimal16(rec);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            memo.getDecimal256(rec, sink);
        }

        @Override
        public int getDecimal32(Record rec) {
            return memo.getDecimal32(rec);
        }

        @Override
        public long getDecimal64(Record rec) {
            return memo.getDecimal64(rec);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return memo.getDecimal8(rec);
        }

        @Override
        public double getDouble(Record rec) {
            return memo.getDouble(rec);
        }

        @Override
        public float getFloat(Record rec) {
            return memo.getFloat(rec);
        }

        @Override
        public byte getGeoByte(Record rec) {
            return memo.getGeoByte(rec);
        }

        @Override
        public int getGeoInt(Record rec) {
            return memo.getGeoInt(rec);
        }

        @Override
        public long getGeoLong(Record rec) {
            return memo.getGeoLong(rec);
        }

        @Override
        public short getGeoShort(Record rec) {
            return memo.getGeoShort(rec);
        }

        @Override
        public int getIPv4(Record rec) {
            return memo.getIPv4(rec);
        }

        @Override
        public int getInt(Record rec) {
            return memo.getInt(rec);
        }

        @Override
        public Interval getInterval(Record rec) {
            return memo.getInterval(rec);
        }

        @Override
        public long getLong(Record rec) {
            return memo.getLong(rec);
        }

        @Override
        public long getLong128Hi(Record rec) {
            return memo.getLong128Hi(rec);
        }

        @Override
        public long getLong128Lo(Record rec) {
            return memo.getLong128Lo(rec);
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            memo.getLong256(rec, sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            return memo.getLong256A(rec);
        }

        @Override
        public Long256 getLong256B(Record rec) {
            return memo.getLong256B(rec);
        }

        @Override
        public RecordCursorFactory getRecordCursorFactory() {
            return memo.getRecordCursorFactory();
        }

        @Override
        public short getShort(Record rec) {
            return memo.getShort(rec);
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return memo.getStrA(rec);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return memo.getStrB(rec);
        }

        @Override
        public int getStrLen(Record rec) {
            return memo.getStrLen(rec);
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return memo.getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return memo.getSymbolB(rec);
        }

        @Override
        public long getTimestamp(Record rec) {
            return memo.getTimestamp(rec);
        }

        @Override
        public int getType() {
            return memo.getType();
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return memo.getVarcharA(rec);
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return memo.getVarcharB(rec);
        }

        @Override
        public int getVarcharSize(Record rec) {
            return memo.getVarcharSize(rec);
        }

        @Override
        public boolean isConstant() {
            return memo.isConstant();
        }

        @Override
        public boolean isRuntimeConstant() {
            return memo.isRuntimeConstant();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(memo.getArg());
        }
    }

    /**
     * The SYMBOL key of a switch read through the switch's memoizer, which owns, initializes and closes it.
     */
    private static final class SymbolKeyView extends SymbolFunction {
        private final SymbolFunction memo;

        private SymbolKeyView(SymbolFunction memo) {
            this.memo = memo;
        }

        @Override
        public int getInt(Record rec) {
            return memo.getInt(rec);
        }

        @Override
        public StaticSymbolTable getStaticSymbolTable() {
            return memo.getStaticSymbolTable();
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return memo.getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return memo.getSymbolB(rec);
        }

        @Override
        public boolean isConstant() {
            return memo.isConstant();
        }

        @Override
        public boolean isRuntimeConstant() {
            return memo.isRuntimeConstant();
        }

        @Override
        public boolean isSymbolTableStatic() {
            return memo.isSymbolTableStatic();
        }

        @Override
        public SymbolTable newSymbolTable() {
            return memo.newSymbolTable();
        }

        @Override
        public boolean supportsParallelism() {
            return memo.supportsParallelism();
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(((MemoizerFunction) memo).getArg());
        }

        @Override
        public CharSequence valueBOf(int key) {
            return memo.valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return memo.valueOf(key);
        }
    }
}
