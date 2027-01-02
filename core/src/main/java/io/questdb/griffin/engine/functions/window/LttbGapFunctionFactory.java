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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * lttb(ts, value, target, gap) window function - the four-argument overload of {@link
 * LttbFunctionFactory}. See that class for the shared implementation, and {@link
 * io.questdb.griffin.engine.table.LttbAlgorithm} for the gap-preserving segment-splitting semantics;
 * this factory only adds the gap threshold argument (a constant interval string such as {@code '1h'},
 * parsed with the same interval rules as SUBSAMPLE lttb's gap argument).
 */
public class LttbGapFunctionFactory extends AbstractWindowFunctionFactory.ResumableArguments {

    // Uppercase 'L' for target (see LttbFunctionFactory): lets a bind-variable target reach
    // newInstance rather than being rejected by overload matching. The gap 's' stays constant-only.
    private static final String SIGNATURE = LttbFunctionFactory.NAME + "(NDLs)";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return LttbFunctionFactory.bindWindow0(
                position,
                args,
                argPositions,
                windowContext,
                true,
                supportNullsDesc()
        );
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isRowSelecting() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final Function result = LttbFunctionFactory.newInstance0(
                position,
                args,
                argPositions,
                configuration,
                sqlExecutionContext,
                true,
                supportNullsDesc()
        );
        // the returned function keeps the gap threshold it parsed, not its argument
        Misc.free(args.getQuick(3));
        return result;
    }
}
