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
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.ResultTypes;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class CaseFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final int returnType = validateAndResolveCommonType(position, args, argPositions, bindContext);
        final int argCount = args.size();
        final int n = argCount % 2 == 1 ? argCount - 1 : argCount;
        for (int i = 1; i < n; i += 2) {
            CaseCommon.validateBoundCast(args.getQuick(i), argPositions.getQuick(i), returnType);
        }
        if (argCount % 2 == 1) {
            CaseCommon.validateBoundCast(args.getQuick(n), argPositions.getQuick(n), returnType);
        }
        if (ColumnType.isNull(returnType)) {
            return bindContext.nextConstant().ofNull(position);
        }
        CaseCommon.checkCaseConstructor(position, returnType);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        final long fold = CaseCommon.checkBranchValueTypes(foldValueTypes(argTypes), argTypes, 1);
        return CaseCommon.getFoldFailureIndex(fold) < 0 ? CaseCommon.getCaseFunctionType(CaseCommon.getFoldCommonType(fold)) : ColumnType.UNDEFINED;
    }

    @Override
    public String getSignature() {
        return "case(V)";
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        int n = args.size();
        final ObjList<Function> vars = new ObjList<>(n);
        final ObjList<Function> argsToPoke = new ObjList<>(n);
        final IntList argTypes = ResultTypes.argTypes(args);
        final long fold = foldValueTypes(argTypes);
        final long checkedFold = CaseCommon.checkBranchValueTypes(fold, argTypes, 1);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);

        Function elseBranch;
        int elseBranchPosition;
        if (n % 2 == 1) {
            elseBranch = args.getQuick(n - 1);
            elseBranchPosition = argPositions.getQuick(n - 1);
            n--;
        } else {
            elseBranch = null;
            elseBranchPosition = 0;
        }

        for (int i = 0; i < n; i += 2) {
            final Function bool = args.getQuick(i);
            if (!ColumnType.isBoolean(bool.getType())) {
                throw SqlException.position(argPositions.getQuick(i)).put("BOOLEAN expected, found ").put(ColumnType.nameOf(bool.getType()));
            }

            final Function value = args.getQuick(i + 1);
            if (i + 1 == failureIndex) {
                throw CaseCommon.foldError(fold, value.getType(), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
            }

            vars.add(bool);
            vars.add(value);
        }

        if (elseBranch != null) {
            if (n == failureIndex) {
                throw CaseCommon.foldError(fold, elseBranch.getType(), elseBranchPosition, "CASE values cannot be bind variables");
            }
        }
        final int checkFailureIndex = CaseCommon.getFoldFailureIndex(checkedFold);
        if (checkFailureIndex >= 0) {
            throw CaseCommon.foldError(checkedFold, args.getQuick(checkFailureIndex).getType(), argPositions.getQuick(checkFailureIndex), "CASE values cannot be bind variables");
        }
        final int returnType = CaseCommon.getFoldCommonType(fold);

        // Next calculate cast functions. A cast can close the value it replaces, so it replaces the
        // value in args too: when this method throws, the caller closes the casts, not the values
        // they replaced.
        for (int i = 1; i < n; i += 2) {
            final Function cast = CaseCommon.getCastFunction(
                    vars.getQuick(i),
                    argPositions.getQuick(i),
                    returnType,
                    configuration,
                    sqlExecutionContext
            );
            args.setQuick(i, cast);
            vars.setQuick(i, cast);
        }

        if (elseBranch != null) {
            elseBranch = CaseCommon.getCastFunction(elseBranch, elseBranchPosition, returnType, configuration, sqlExecutionContext);
            args.setQuick(n, elseBranch);
        }

        // args() holds what the picker evaluates, the casts to the common type rather than the
        // values they wrap: isThreadSafe(), init() and close() read it, and a decimal cast is
        // not thread-safe.
        argsToPoke.addAll(vars);
        if (elseBranch != null) {
            argsToPoke.add(elseBranch);
        }

        final int argsLen = vars.size();
        final Function elseB = elseBranch != null ? elseBranch : Constants.getNullConstant(returnType);

        final CaseFunctionPicker picker = record -> {
            for (int i = 0; i < argsLen; i += 2) {
                if (vars.getQuick(i).getBool(record)) {
                    return vars.getQuick(i + 1);
                }
            }
            return elseB;
        };

        return CaseCommon.getCaseFunction(position, returnType, picker, argsToPoke);
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        throw SqlException.$(sqlPos, "CASE values cannot be bind variables");
    }

    @Override
    public int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) throws SqlException {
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
        final int returnType = validateAndResolveCommonType(position, args, argPositions, bindContext);
        CaseCommon.checkCaseConstructor(position, returnType);
        return CaseCommon.getCaseFunctionType(returnType);
    }

    private static int validateAndResolveCommonType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            BindCallContext bindContext
    ) throws SqlException {
        int n = args.size();
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        for (int i = 0; i < n; i++) {
            argTypes.add(args.getQuick(i).getDataType());
        }
        final long fold = foldValueTypes(argTypes);
        final long checkedFold = CaseCommon.checkBranchValueTypes(fold, argTypes, 1);
        final int failureIndex = CaseCommon.getFoldFailureIndex(fold);

        final boolean hasElse = n % 2 == 1;
        if (hasElse) {
            n--;
        }
        for (int i = 0; i < n; i += 2) {
            final int condType = argTypes.getQuick(i);
            if (!ColumnType.isBoolean(condType)) {
                throw SqlException.position(argPositions.getQuick(i)).put("BOOLEAN expected, found ").put(ColumnType.nameOf(condType));
            }
            if (i + 1 == failureIndex) {
                throw CaseCommon.foldError(fold, argTypes.getQuick(i + 1), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
            }
        }
        if (hasElse && n == failureIndex) {
            throw CaseCommon.foldError(fold, argTypes.getQuick(n), argPositions.getQuick(n), "CASE values cannot be bind variables");
        }
        final int checkFailureIndex = CaseCommon.getFoldFailureIndex(checkedFold);
        if (checkFailureIndex >= 0) {
            throw CaseCommon.foldError(checkedFold, argTypes.getQuick(checkFailureIndex), argPositions.getQuick(checkFailureIndex), "CASE values cannot be bind variables");
        }
        return CaseCommon.getFoldCommonType(fold);
    }

    /**
     * Folds the THEN values and then the ELSE value, see {@link CaseCommon#foldValueType}.
     */
    private static long foldValueTypes(IntList argTypes) {
        final int n = argTypes.size();
        long fold = CaseCommon.EMPTY_FOLD;
        for (int i = 1; i < n; i += 2) {
            fold = CaseCommon.foldValueType(fold, argTypes.getQuick(i), i);
        }
        if (n % 2 == 1) {
            fold = CaseCommon.foldValueType(fold, argTypes.getQuick(n - 1), n - 1);
        }
        return fold;
    }
}
