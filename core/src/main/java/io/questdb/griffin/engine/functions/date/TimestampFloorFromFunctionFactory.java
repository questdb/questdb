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

package io.questdb.griffin.engine.functions.date;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;


/**
 * Floors timestamps with modulo relative to a timestamp from 1970-01-01.
 * Takes a stride (i.e. 5d), the timestamp to round, and the offset timestamp.
 */
public class TimestampFloorFromFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final CharSequence str = ((ConstantExpression) args.getQuick(0)).getStr();
        final int unitPos = argPositions.getQuick(0);
        final int stride = CommonUtils.getStrideMultiple(str, unitPos);
        final char unit = CommonUtils.getStrideUnit(str, unitPos);
        TimestampFloorFunctions.validateStride(ColumnType.getImplicitTimestampType(args.getQuick(1).getDataType()), stride, unit, unitPos);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(1));
    }

    @Override
    public String getSignature() {
        return TimestampFloorFunctionFactory.NAME + "(sNn)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 1;
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int position = call.argumentAt(0).getPosition();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(call.getDataType());
        return TimestampFloorOffsetFunction.invert(io, timestampDriver, CommonUtils.getStrideUnit(str, position), CommonUtils.getStrideMultiple(str, position),
                floorOrigin(timestampDriver, arguments.constant(call.argumentAt(2)).getTimestamp(null), call.argumentAt(2).getDataType()));
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final CharSequence str = args.getQuick(0).getStrA(null);
        final int stride = CommonUtils.getStrideMultiple(str, argPositions.getQuick(0));
        final char unit = CommonUtils.getStrideUnit(str, argPositions.getQuick(0));
        final Function timestampFunc = args.getQuick(1);
        int timestampType = ColumnType.getImplicitTimestampType(timestampFunc.getType());
        final long from = floorOrigin(ColumnType.getTimestampDriver(timestampType), args.getQuick(2).getTimestamp(null), args.getQuick(2).getType());
        Misc.free(args.getQuick(0));
        Misc.free(args.getQuick(2));
        return new TimestampFloorOffsetFunction(TimestampFloorFunctionFactory.NAME, timestampFunc, unit, stride, from, timestampType);
    }

    @Override
    public boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final long origin = floorOrigin(driver, arguments.constant(call.argumentAt(2)).getTimestamp(null), call.argumentAt(2).getDataType());
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int position = call.argumentAt(0).getPosition();
        MonotonicTimestampFunctionFactory.mapFloorWithOriginRange(range, origin, driver,
                CommonUtils.getStrideMultiple(str, position), CommonUtils.getStrideUnit(str, position));
        return true;
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        if (!(call.argumentAt(0) instanceof ConstantExpression) || !(call.argumentAt(2) instanceof ConstantExpression)) {
            return false;
        }
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int position = call.argumentAt(0).getPosition();
        final int type = call.getDataType();
        final long from = floorOrigin(ColumnType.getTimestampDriver(type), arguments.constant(call.argumentAt(2)).getTimestamp(null), call.argumentAt(2).getDataType());
        return TimestampFloorOffsetFunction.preservesOrder(call.argumentAt(1).getDataType(), type,
                CommonUtils.getStrideUnit(str, position), CommonUtils.getStrideMultiple(str, position), from);
    }

    /**
     * The FROM origin in the timestamp type of the floor: {@link Numbers#LONG_NULL} for a NULL FROM, which floors on
     * the calendar grid.
     */
    static long floorOrigin(TimestampDriver timestampDriver, long from, int fromType) {
        return from == Numbers.LONG_NULL ? Numbers.LONG_NULL : timestampDriver.from(from, ColumnType.getTimestampType(fromType));
    }
}
