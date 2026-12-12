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
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;


public class EqGeoHashStrFunctionFactory extends EqGeoHashGeoHashFunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args.getQuick(1) instanceof ConstantExpression strExpr) {
            final int geoType = args.getQuick(0).getDataType();
            final int bits = ColumnType.getGeoHashBits(geoType);
            final CharSequence str = ColumnType.tagOf(strExpr.getDataType()) == ColumnType.CHAR
                    ? (strExpr.getCharValue() != 0 ? strExpr.getChars() : null)
                    : strExpr.getStr();
            CastStrToGeoHashFunctionFactory.parseGeoHash(str, position, bits);
        }
        return null;
    }

    /**
     * Text may parse to the NULL geohash, the empty text for one.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.UNKNOWN;
    }

    @Override
    public String getSignature() {
        return "=(GS)";
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function strFunc = args.getQuick(1);
        args.set(1, CastStrToGeoHashFunctionFactory.newInstance(position, args.getQuick(0).getType(), strFunc));
        // a constant string becomes a geohash constant that does not reference strFunc,
        // and args no longer holds strFunc, so this factory closes it here
        if (strFunc.isConstant()) {
            Misc.free(strFunc);
        }
        return super.newInstance(position, args, argPositions, configuration, sqlExecutionContext);
    }
}
