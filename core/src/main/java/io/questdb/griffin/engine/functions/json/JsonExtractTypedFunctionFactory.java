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

package io.questdb.griffin.engine.functions.json;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * Hidden function that intrusively handles typed (i.e. non-VARCHAR) JSON extraction.
 * This is exclusively to be called via a SQL rewrite of from the form `json_extract(json, path)::type`,
 * as performed by the SqlParser.
 */
public class JsonExtractTypedFunctionFactory implements FunctionFactory {

    private static final String SIGNATURE = JsonExtractSupportingState.EXTRACT_FUNCTION_NAME + "(ØØi)";

    public static boolean isIntrusivelyOptimized(int columnType) {
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN:
            case ColumnType.SHORT:
            case ColumnType.INT:
            case ColumnType.LONG:
            case ColumnType.FLOAT:
            case ColumnType.DOUBLE:
            case ColumnType.DATE:
            case ColumnType.TIMESTAMP:
            case ColumnType.IPv4:
                return true;
            default:
                return false;
        }
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression path = args.getQuick(1);
        if (path.getDataType() != ColumnType.UNDEFINED && !path.isConstantOrRuntimeConstant()) {
            throw SqlException.$(argPositions.getQuick(1), "constant or bind variable expected");
        }
        parseTargetType(position, args.getQuick(2));
        return null;
    }

    @Override
    public Constness getConstness() {
        return Constness.RUNTIME_CONSTANT;
    }

    /**
     * Over a NULL document or path the function returns the NULL of the target type, false for BOOLEAN and zero for
     * SHORT, which has no NULL.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        if (argValues.getQuick(0) != NullValue.NULL && argValues.getQuick(1) != NullValue.NULL
                || !(args.getQuick(2) instanceof ConstantExpression targetType) || targetType.getDataType() != ColumnType.INT) {
            return NullValue.UNKNOWN;
        }
        return switch (ColumnType.tagOf(targetType.getInt())) {
            case ColumnType.BOOLEAN -> NullValue.FALSE;
            case ColumnType.SHORT -> NullValue.UNKNOWN;
            default -> NullValue.NULL;
        };
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function json = args.getQuick(0);
        final Function path = args.getQuick(1);

        if (path.getType() != ColumnType.UNDEFINED && !path.isConstant() && !path.isRuntimeConstant()) {
            throw SqlException.$(argPositions.getQuick(1), "constant or bind variable expected");
        }

        final Function targetTypeFunc = args.getQuick(2);
        final int targetType = parseTargetType(position, targetTypeFunc);
        final int maxSize = configuration.getStrFunctionMaxBufferLength();
        // A json_extract expression carries exactly one value per row, so every read of it has to
        // derive from its declared width rather than parse the JSON again at the width being read.
        // BOOLEAN, SHORT, INT, LONG, FLOAT, DATE and TIMESTAMP each get a one-value variant for that.
        // DOUBLE keeps the base because it promotes to nothing wider - every CastDoubleTo* reads
        // getDouble(). IPv4 keeps it for a different reason: every CastIPv4To* reads getIPv4(), and
        // although its overload row does carry STRING and VARCHAR, IPv4Function throws on getStrA
        // and getVarcharA, so there is no reference behaviour at string width to disagree with.
        // The unit question DATE and TIMESTAMP raise - DATE is milliseconds and TIMESTAMP is micros or
        // nanos, so a read at another width has to agree on a unit and not just on a number - is
        // answered the way DateFunction and TimestampFunction already answer it: the promoted read
        // scales the declared type's own value, LONG carrying the declared unit unchanged.
        final Function result = switch (ColumnType.tagOf(targetType)) {
            case ColumnType.BOOLEAN -> new JsonExtractBooleanFunction(targetType, json, path, maxSize);
            case ColumnType.SHORT -> new JsonExtractShortFunction(targetType, json, path, maxSize);
            case ColumnType.INT -> new JsonExtractIntFunction(targetType, json, path, maxSize);
            case ColumnType.LONG -> new JsonExtractLongFunction(targetType, json, path, maxSize);
            case ColumnType.FLOAT -> new JsonExtractFloatFunction(targetType, json, path, maxSize);
            case ColumnType.DATE -> new JsonExtractDateFunction(targetType, json, path, maxSize);
            case ColumnType.TIMESTAMP -> new JsonExtractTimestampFunction(targetType, json, path, maxSize);
            default -> new JsonExtractFunction(targetType, json, path, maxSize);
        };
        Misc.free(targetTypeFunc);
        return result;
    }

    @Override
    public int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression path = args.getQuick(1);
        if (path.getDataType() != ColumnType.UNDEFINED && !path.isConstantOrRuntimeConstant()) {
            throw SqlException.$(argPositions.getQuick(1), "constant or bind variable expected");
        }
        return parseTargetType(position, args.getQuick(2));
    }

    private static int parseTargetType(int position, BoundExpression targetTypeExpr) throws SqlException {
        if (targetTypeExpr instanceof ConstantExpression constant) {
            final int targetType = constant.getInt();
            if (isIntrusivelyOptimized(ColumnType.tagOf(targetType))) {
                return targetType;
            }
        }
        throw SqlException.position(position).put("please use json_extract(json,path)::type semantic");
    }

    private static int parseTargetType(int position, Function targetTypeFn) throws SqlException {
        // this is internal undocumented function, which is triggered via SQL rewrite.
        // The invocation is triggered by calling `json_extract(json,path)::type`.
        // Therefore, we have to validate type input to provide user with actionable error message.
        if (targetTypeFn != null && targetTypeFn.isConstant()) {
            final int targetType = targetTypeFn.getInt(null);
            if (isIntrusivelyOptimized(ColumnType.tagOf(targetType))) {
                return targetType;
            }
        }
        throw SqlException.position(position).put("please use json_extract(json,path)::type semantic");
    }
}
