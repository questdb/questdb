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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;

import java.util.Locale;
import java.util.function.LongUnaryOperator;

final class BatchTimestampPart {
    static FixedWidthKernel compile(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner, Part part) throws SqlException {
        final BoundExpression arg = call.argumentAt(0);
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(arg.getDataType()));
        final FixedWidthKernel timestamp = owner.timestamp(arg, input);
        return row -> part.of(driver, timestamp.get(row));
    }

    static LongUnaryOperator extract(CharSequence part, int position, TimestampDriver driver) throws SqlException {
        if (part == null) {
            throw SqlException.$(position, "part cannot be NULL");
        }
        return switch (part.toString().toLowerCase(Locale.ROOT)) {
            case "century" -> driver::getCentury;
            case "day" -> driver::getDayOfMonth;
            case "decade" -> driver::getDecade;
            case "dow" -> driver::getDow;
            case "doy" -> driver::getDoy;
            case "epoch" -> driver::toSeconds;
            case "hour" -> driver::getHourOfDay;
            case "isodow" -> driver::getDayOfWeek;
            case "isoyear" -> driver::getIsoYear;
            case "microseconds" -> driver::getMicrosOfSecond;
            case "millennium" -> driver::getMillennium;
            case "milliseconds" -> driver::getMillisOfSecond;
            case "minute" -> driver::getMinuteOfHour;
            case "month" -> driver::getMonthOfYear;
            case "nanoseconds" -> driver::getNanosOfSecond;
            case "quarter" -> driver::getQuarter;
            case "second" -> driver::getSecondOfMinute;
            case "week" -> driver::getWeek;
            case "year" -> driver::getYear;
            default -> throw SqlException.position(position).put("unsupported part '").put(part).put('\'');
        };
    }

    @FunctionalInterface
    interface Part {
        long of(TimestampDriver driver, long timestamp);
    }
}
