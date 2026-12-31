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

package io.questdb.griffin.engine.functions.cast;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class CastNullTypeFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() != 2) {
            throw SqlException.$(position, "cast accepts 2 arguments");
        }
        final int targetType = args.getQuick(1).getDataType();
        if (ColumnType.isArray(targetType)) {
            return null;
        }
        return bindContext.nullConstant(resultType(targetType), position);
    }

    @Override
    public Constness getConstness() {
        return Constness.CONSTANT;
    }

    @Override
    public int getResultType(IntList argTypes) {
        if (argTypes.size() != 2) {
            return ColumnType.UNDEFINED;
        }
        return resultType(argTypes.getQuick(1));
    }

    @Override
    public String getSignature() {
        return "cast(oV)";
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (args.size() == 2) {
            final Function nullConstant = Constants.getNullConstant(args.getQuick(1).getType());
            Misc.freeObjList(args);
            return nullConstant;
        }
        throw SqlException.$(position, "cast accepts 2 arguments");
    }

    @Override
    public int resolveResultType(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() != 2) {
            throw SqlException.$(position, "cast accepts 2 arguments");
        }
        return resultType(args.getQuick(1).getDataType());
    }

    /**
     * The type of the NULL a cast to {@code targetType} gives: a type no column holds casts NULL to untyped NULL.
     */
    private static int resultType(int targetType) {
        return switch (targetType) {
            case ColumnType.REGCLASS, ColumnType.REGPROCEDURE, ColumnType.ARRAY_STRING, ColumnType.UNDEFINED ->
                    ColumnType.NULL;
            default -> targetType;
        };
    }
}
