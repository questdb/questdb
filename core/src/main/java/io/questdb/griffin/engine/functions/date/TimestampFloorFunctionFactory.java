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
import io.questdb.griffin.TimestampPrecisionUse;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class TimestampFloorFunctionFactory implements FunctionFactory, MonotonicTimestampFunctionFactory {
    public static final String NAME = "timestamp_floor";

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final CharSequence str = ((ConstantExpression) args.getQuick(0)).getStr();
        final int stride = stride(str);
        final char c = stride > 0 ? unit(str) : 1;
        unitName(c, str, argPositions.getQuick(0));
        TimestampFloorFunctions.validateStride(ColumnType.getImplicitTimestampType(args.getQuick(1).getDataType()), stride, c, argPositions.getQuick(0));
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.getImplicitTimestampType(argTypes.getQuick(1));
    }

    @Override
    public String getSignature() {
        return NAME + "(sN)";
    }

    @Override
    public int getTimestampArgumentIndex(FunctionExpression call, ConstantArguments arguments) {
        return 1;
    }

    @Override
    public TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        final CharSequence unit = firstArgument instanceof ConstantExpression constant ? constant.getChars() : null;
        return unit == null || unit.isEmpty() ? TimestampPrecisionUse.DEPENDENT : TimestampPrecisionUse.ofFloor(stride(unit), unit(unit));
    }

    @Override
    public int invertTimestampInterval(FunctionExpression call, Interval io, boolean isTimestampArgMonotonic, ConstantArguments arguments) throws SqlException {
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int stride = stride(str);
        final String unit = unitName(stride > 0 ? unit(str) : 1, str, call.argumentAt(0).getPosition());
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(call.getDataType());
        return stride > 1 ? TimestampFloorFunctions.invertFloorWithStride(io, timestampDriver, unit, stride)
                : TimestampFloorFunctions.invertFloor(io, timestampDriver, unit);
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
        final int stride = stride(str);
        final char c = stride > 0 ? unit(str) : 1;
        Function arg = args.getQuick(1);
        int timestampType = ColumnType.getImplicitTimestampType(arg.getType());
        final String unit = unitName(c, str, argPositions.getQuick(0));
        Misc.free(args.getQuick(0));
        return createFloorFunction(arg, unit, stride, timestampType);
    }

    @Override
    public boolean mapTimestampRange(FunctionExpression call, ConstantArguments arguments, Interval range) throws SqlException {
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int stride = stride(str);
        final String unit = unitName(stride > 0 ? unit(str) : 1, str, call.argumentAt(0).getPosition());
        final TimestampDriver driver = ColumnType.getTimestampDriver(call.getDataType());
        final long lo = stride > 1 ? driver.getTimestampFloorWithStrideMethod(unit).floor(range.getLo(), stride)
                : driver.getTimestampFloorMethod(unit).floor(range.getLo());
        MonotonicTimestampFunctionFactory.mapFloorRange(range, lo);
        return true;
    }

    @Override
    public boolean preservesTimestampOrder(FunctionExpression call, ConstantArguments arguments) throws SqlException {
        if (!(call.argumentAt(0) instanceof ConstantExpression)) {
            return false;
        }
        final CharSequence str = arguments.constant(call.argumentAt(0)).getStrA(null);
        final int stride = stride(str);
        final String unit = unitName(stride > 0 ? unit(str) : 1, str, call.argumentAt(0).getPosition());
        final int argumentType = call.argumentAt(1).getDataType();
        return stride > 1 ? TimestampFloorFunctions.preservesStrideFloorOrder(argumentType, call.getDataType(), unit, stride)
                : TimestampFloorFunctions.preservesFloorOrder(argumentType, call.getDataType(), unit);
    }

    public static TimestampDriver.TimestampFloorMethod floorMethod(TimestampDriver driver, CharSequence units, int position) throws SqlException {
        final int stride = stride(units);
        final String name = unitName(stride > 0 ? unit(units) : 1, units, position);
        if (stride > 1) {
            final TimestampDriver.TimestampFloorWithStrideMethod floor = driver.getTimestampFloorWithStrideMethod(name);
            return value -> floor.floor(value, stride);
        }
        return driver.getTimestampFloorMethod(name);
    }

    private static Function createFloorFunction(Function arg, String unit, int stride, int timestampType) {
        if (stride > 1) {
            return new TimestampFloorFunctions.TimestampFloorWithStrideFunction(arg, unit, stride, timestampType);
        } else {
            return new TimestampFloorFunctions.TimestampFloorFunction(arg, unit, timestampType);
        }
    }

    private static SqlException invalidUnit(char unit, CharSequence str, int position) {
        return unit == 0
                ? SqlException.position(position).put("invalid unit 'null'")
                : SqlException.position(position).put("invalid unit '").put(str).put('\'');
    }

    /**
     * The stride of a unit spelling: the number before its unit letter, 1 without one or for a null spelling, and 0
     * for an invalid one.
     */
    private static int stride(CharSequence str) {
        if (str == null || str.length() < 2) {
            return 1;
        }
        try {
            return Numbers.parseInt(str, 0, str.length() - 1);
        } catch (NumericException e) {
            return 0;
        }
    }

    /**
     * The last letter of a unit spelling: 0 for a null spelling, 1 for an empty one.
     */
    private static char unit(CharSequence str) {
        if (str == null) {
            return 0;
        }
        return str.isEmpty() ? 1 : str.charAt(str.length() - 1);
    }

    private static String unitName(char c, CharSequence str, int position) throws SqlException {
        return switch (c) {
            case 'M' -> "month";
            case 'y' -> "year";
            case 'w' -> "week";
            case 'd' -> "day";
            case 'h' -> "hour";
            case 'm' -> "minute";
            case 's' -> "second";
            case 'T' -> "millisecond";
            case 'U' -> "microsecond";
            case 'n' -> "nanosecond";
            default -> throw invalidUnit(c, str, position);
        };
    }
}
