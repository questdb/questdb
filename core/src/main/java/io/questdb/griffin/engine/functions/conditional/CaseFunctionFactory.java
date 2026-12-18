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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;

public class CaseFunctionFactory implements FunctionFactory {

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
        int returnType = -1;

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

        // Even unreachable branches contribute to the type of the result.
        for (int i = 0; i < n; i += 2) {
            final Function bool = args.getQuick(i);
            if (!ColumnType.isBoolean(bool.getType())) {
                throw SqlException.position(argPositions.getQuick(i)).put("BOOLEAN expected, found ").put(ColumnType.nameOf(bool.getType()));
            }

            final Function value = args.getQuick(i + 1);
            returnType = CaseCommon.getCommonType(returnType, value.getType(), argPositions.getQuick(i + 1), "CASE values cannot be bind variables");
        }

        if (elseBranch != null) {
            returnType = CaseCommon.getCommonType(returnType, elseBranch.getType(), elseBranchPosition, "CASE values cannot be bind variables");
        }

        // Next calculate cast functions. A cast can close the value it replaces, so it replaces the
        // value in args too: when this method throws, the caller closes the casts, not the values
        // they replaced.
        final ObjList<Function> live = new ObjList<>(args.size());
        Function firstTrue = null;
        for (int i = 0; i < n; i += 2) {
            final Function condition = args.getQuick(i);
            final Function cast = CaseCommon.getCastToCommonTypeFunction(
                    args.getQuick(i + 1),
                    argPositions.getQuick(i + 1),
                    returnType,
                    configuration,
                    sqlExecutionContext
            );
            args.setQuick(i + 1, cast);
            // The first constant true becomes the fallback for earlier, row-dependent WHENs.
            // Keep runtime constants (including bind variables) for the next execution.
            if (firstTrue != null || condition == BooleanConstant.FALSE) {
                args.setQuick(i, Misc.free(condition));
                args.setQuick(i + 1, Misc.free(cast));
            } else if (condition == BooleanConstant.TRUE) {
                firstTrue = cast;
            } else {
                live.add(condition);
                live.add(cast);
            }
        }

        if (elseBranch != null) {
            elseBranch = CaseCommon.getCastToCommonTypeFunction(elseBranch, elseBranchPosition, returnType, configuration, sqlExecutionContext);
            args.setQuick(n, elseBranch);
        }

        if (firstTrue != null) {
            if (elseBranch != null) {
                args.setQuick(n, Misc.free(elseBranch));
            }
            elseBranch = firstTrue;
        }

        // args() drives constant folding, init(), isThreadSafe() and close(). Keep exactly
        // the conditions and cast values the picker can still reach.
        final int argsLen = live.size();
        if (elseBranch != null) {
            live.add(elseBranch);
        }

        final Function elseB = elseBranch != null ? elseBranch : Constants.getNullConstant(returnType);
        final CaseFunctionPicker picker = record -> {
            for (int i = 0; i < argsLen; i += 2) {
                if (live.getQuick(i).getBool(record)) {
                    return live.getQuick(i + 1);
                }
            }
            return elseB;
        };

        return CaseCommon.getCaseFunction(position, returnType, picker, live);
    }

    @Override
    public int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        throw SqlException.$(sqlPos, "CASE values cannot be bind variables");
    }
}
