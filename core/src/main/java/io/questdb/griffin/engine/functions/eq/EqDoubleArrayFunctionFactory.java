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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.EqualityFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public class EqDoubleArrayFunctionFactory implements EqualityFunctionFactory {

    /**
     * Returns true when '=' finds no array of the one type equal to an array of the other: both
     * types have known dimensionality, and it differs. An array bind variable has weak
     * dimensionality until it is bound, so '=' compares it at run time.
     */
    public static boolean isAlwaysUnequal(int leftType, int rightType) {
        final int leftDims = ColumnType.decodeWeakArrayDimensionality(leftType);
        final int rightDims = ColumnType.decodeWeakArrayDimensionality(rightType);
        return leftDims > 0 && rightDims > 0 && leftDims != rightDims;
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) {
        if (isAlwaysUnequal(args.getQuick(0).getDataType(), args.getQuick(1).getDataType())) {
            return bindContext.nextConstant().ofBoolean(false, position);
        }
        return null;
    }

    @Override
    public String getSignature() {
        return "=(D[]D[])";
    }

    @Override
    public boolean isBoolean() {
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
        final Function left = args.getQuick(0);
        final Function right = args.getQuick(1);
        if (isAlwaysUnequal(left.getType(), right.getType())) {
            left.close();
            right.close();
            return BooleanConstant.FALSE;
        }
        // the function handles weak dimensions cases
        return new Func(left, right);
    }

    private static class Func extends AbstractEqBinaryFunction {

        public Func(Function left, Function right) {
            super(left, right);
        }

        @Override
        public boolean getBool(Record rec) {
            return negated != left.getArray(rec).arrayEquals(right.getArray(rec));
        }

        @Override
        public final String getName() {
            if (negated) {
                return "!=";
            } else {
                return "=";
            }
        }
    }
}
