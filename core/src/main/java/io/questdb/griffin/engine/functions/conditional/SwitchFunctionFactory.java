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
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.FunctionFlags;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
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
        int n = args.size();
        final Function keyFunction = args.getQuick(0);
        final boolean isNullOperand = ColumnType.isNull(keyFunction.getType());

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
        // '=' compares a FLOAT at DOUBLE width, so a FLOAT operand's keys are read as DOUBLE
        final int keyCastType = ColumnType.tagOf(keyType) == ColumnType.FLOAT ? ColumnType.DOUBLE : keyType;
        int nullKeyIndex = -1;
        for (int i = 1; i < n; i += 2) {
            final Function keyFunc = args.getQuick(i);
            final int keyArgType = keyFunc.getType();
            if (!keyFunc.isConstant()) {
                throw SqlException.$(argPositions.getQuick(i), "constant expected");
            }
            if (nullKeyIndex < 0 && keyFunc.isNullConstant()) {
                nullKeyIndex = i;
            }

            if (!ColumnType.isConvertibleFrom(keyArgType, keyType)) {
                throw SqlException.position(argPositions.getQuick(i))
                        .put("type mismatch [expected=").put(ColumnType.nameOf(keyType))
                        .put(", actual=").put(ColumnType.nameOf(keyArgType))
                        .put(']');
            }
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
        }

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
            final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
            argsToPoke.add(elseB);
            argsToPoke.add(keyFunction);
            final Function caseFunction = CaseCommon.getCaseFunction(position, returnType, record -> branch, argsToPoke, branches);
            // The keys only picked the branch, and the CASE does not hold them. Free them once it
            // exists: on an earlier error the caller frees them with the rest of args.
            for (int i = 1; i < n; i += 2) {
                args.setQuick(i, Misc.free(args.getQuick(i)));
            }
            return caseFunction;
        }

        return switch (ColumnType.tagOf(keyType)) {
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

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        if (argPos == 0) {
            throw SqlException.$(sqlPos, "bind variable is not supported here, please use column instead");
        } else {
            throw SqlException.$(sqlPos, "CASE values cannot be bind variables");
        }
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

    // the type the keys are read as: the operand's, or for a NULL operand the first non-NULL key's
    private static int keyTypeOf(ObjList<Function> args, int n) {
        int type = args.getQuick(0).getType();
        for (int i = 1; i < n && ColumnType.isNull(type); i += 2) {
            type = args.getQuick(i).getType();
        }
        return type;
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
        final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, branches);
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
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, new CaseBranches.Values(values, elseB));
    }

    private Function getElseFunction(int valueType, Function elseBranch) {
        return elseBranch != null ? elseBranch : Constants.getNullConstant(valueType);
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
        final CaseBranches.Values branches;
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
            final ObjList<Function> thenValues = new ObjList<>(1);
            thenValues.add(branch);
            branches = new CaseBranches.Values(thenValues, elseB);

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
            final ObjList<Function> thenValues = new ObjList<>(2);
            thenValues.add(branchA);
            thenValues.add(branchB);
            // a BOOLEAN key is either value, NULL reads as false: no row reaches the ELSE, which
            // is freed below, so the branch of the false key stands in for it
            branches = new CaseBranches.Values(thenValues, a ? branchB : branchA);
        } else {
            throw SqlException.$(argPositions.getQuick(5), "too many branches");
        }

        final Function caseFunction = CaseCommon.getCaseFunction(position, returnType, picker, argsToPoke, branches);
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

        final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, branches);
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
        final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, branches);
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
            return new SymbolSwitchConstIntFunction(
                    keyFunction,
                    strKeys.getQuick(0),
                    keyBranches.getQuick(0).getInt(null),
                    elseB.getInt(null)
            );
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
        // the THEN values, the NULL key's last
        final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);
        // picker must be last so its init() runs after keyFunction is initialized
        argsToPoke.add(picker);
        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, branches);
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
        final CaseBranches.Values branches = new CaseBranches.Values(new ObjList<>(argsToPoke), elseB);
        argsToPoke.add(elseB);
        argsToPoke.add(keyFunction);

        return CaseCommon.getCaseFunction(position, valueType, picker, argsToPoke, branches);
    }

    @FunctionalInterface
    private interface IntMethod {
        int getKey(Function function, Record record);
    }

    @FunctionalInterface
    private interface LongMethod {
        long getKey(Function function, Record record);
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

        @Override
        public boolean hasPerCallState() {
            return FunctionFlags.hasPerCallState(elseFunc, keyFunction, nullFunc);
        }

        @Override
        public boolean isNonDeterministic() {
            return FunctionFlags.isNonDeterministic(elseFunc, keyFunction, nullFunc);
        }

        @Override
        public boolean isRandom() {
            return FunctionFlags.isRandom(elseFunc, keyFunction, nullFunc);
        }

        @Override
        public boolean isStableWithinExecution() {
            return FunctionFlags.isStableWithinExecution(elseFunc, keyFunction, nullFunc);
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
    private static class SymbolSwitchConstIntFunction extends IntFunction implements CaseBranches {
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
        // the two values as functions, see CaseBranches
        private final Function elseFunction;
        private final int elseValue;
        private final float floatElseValue;
        private final float floatThenValue;
        private final SymbolFunction keyFunction;
        private final long longElseValue;
        private final long longThenValue;
        private final String strKey;
        private final ObjList<Function> thenFunctions = new ObjList<>(1);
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
            this.thenFunctions.add(IntConstant.newInstance(thenValue));
            this.elseFunction = IntConstant.newInstance(elseValue);
        }

        @Override
        public @NotNull Function getElseValue() {
            return elseFunction;
        }

        @Override
        public @NotNull ObjList<Function> getThenValues() {
            return thenFunctions;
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

        @Override
        public boolean hasPerCallState() {
            return FunctionFlags.hasPerCallState(elseFunction, keyFunction) || FunctionFlags.hasPerCallState(thenFunctions);
        }

        @Override
        public boolean isNonDeterministic() {
            return FunctionFlags.isNonDeterministic(elseFunction, keyFunction) || FunctionFlags.isNonDeterministic(thenFunctions);
        }

        @Override
        public boolean isRandom() {
            return FunctionFlags.isRandom(elseFunction, keyFunction) || FunctionFlags.isRandom(thenFunctions);
        }

        @Override
        public boolean isStableWithinExecution() {
            return FunctionFlags.isStableWithinExecution(elseFunction, keyFunction) && FunctionFlags.isStableWithinExecution(thenFunctions);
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

        @Override
        public boolean hasPerCallState() {
            return super.hasPerCallState() || FunctionFlags.hasPerCallState(branch1, branch2);
        }

        @Override
        public boolean isNonDeterministic() {
            return super.isNonDeterministic() || FunctionFlags.isNonDeterministic(branch1, branch2);
        }

        @Override
        public boolean isRandom() {
            return super.isRandom() || FunctionFlags.isRandom(branch1, branch2);
        }

        @Override
        public boolean isStableWithinExecution() {
            return super.isStableWithinExecution() && FunctionFlags.isStableWithinExecution(branch1, branch2);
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

        @Override
        public boolean hasPerCallState() {
            return super.hasPerCallState() || FunctionFlags.hasPerCallState(keyBranches);
        }

        @Override
        public boolean isNonDeterministic() {
            return super.isNonDeterministic() || FunctionFlags.isNonDeterministic(keyBranches);
        }

        @Override
        public boolean isRandom() {
            return super.isRandom() || FunctionFlags.isRandom(keyBranches);
        }

        @Override
        public boolean isStableWithinExecution() {
            return super.isStableWithinExecution() && FunctionFlags.isStableWithinExecution(keyBranches);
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

        @Override
        public boolean hasPerCallState() {
            return super.hasPerCallState() || FunctionFlags.hasPerCallState(branch);
        }

        @Override
        public boolean isNonDeterministic() {
            return super.isNonDeterministic() || FunctionFlags.isNonDeterministic(branch);
        }

        @Override
        public boolean isRandom() {
            return super.isRandom() || FunctionFlags.isRandom(branch);
        }

        @Override
        public boolean isStableWithinExecution() {
            return super.isStableWithinExecution() && FunctionFlags.isStableWithinExecution(branch);
        }
    }
}
