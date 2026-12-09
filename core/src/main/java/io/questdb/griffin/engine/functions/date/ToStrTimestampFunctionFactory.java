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
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf16Sink;
import org.jetbrains.annotations.Nullable;

public class ToStrTimestampFunctionFactory implements FunctionFactory {

    private static final FiberLocal<StringSink> tlSink = new FiberLocal<>(StringSink::new);

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final CharSequence format = ((ConstantExpression) args.getQuick(1)).getText();
        if (format == null) {
            throw SqlException.$(argPositions.getQuick(1), "format must not be null");
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(args.getQuick(0).getDataType()));
        driver.getTimestampDateFormatFactory().get(format);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public String getSignature() {
        return "to_str(Ns)";
    }

    @Override
    public boolean isConstructionDeferrable(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration) throws SqlException {
        final Function var = args.getQuick(0);
        timestampFormat(args.getQuick(1), argPositions, ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(var.getType())));
        return !var.isConstant();
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        Function var = args.getQuick(0);
        TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getImplicitTimestampType(var.getType()));
        DateFormat timestampFormat = timestampFormat(args.getQuick(1), argPositions, driver);
        if (var.isConstant()) {
            long value = var.getTimestamp(null);
            if (value == Numbers.LONG_NULL) {
                Misc.freeObjList(args);
                return StrConstant.NULL;
            }

            StringSink sink = tlSink.get();
            sink.clear();
            timestampFormat.format(value, configuration.getDefaultDateLocale(), "Z", sink);
            Misc.freeObjList(args);
            return StrConstant.fromValue(sink);
        }

        Misc.free(args.getQuick(1));
        return new ToCharDateFFunc(args.getQuick(0), timestampFormat, configuration.getDefaultDateLocale());
    }

    /**
     * The format a constant format argument spells for the driver; raises the error for a NULL format.
     */
    private static DateFormat timestampFormat(Function fmt, IntList argPositions, TimestampDriver driver) throws SqlException {
        final CharSequence format = fmt.getStrA(null);
        if (format == null) {
            throw SqlException.$(argPositions.getQuick(1), "format must not be null");
        }
        return driver.getTimestampDateFormatFactory().get(format);
    }

    private static class ToCharDateFFunc extends StrFunction implements UnaryFunction {
        final Function arg;
        final DateFormat format;
        final DateLocale locale;
        final StringSink sinkA;
        final StringSink sinkB;

        public ToCharDateFFunc(Function arg, DateFormat format, DateLocale timestampLocale) {
            this.arg = arg;
            this.format = format;
            locale = timestampLocale;
            sinkA = new StringSink();
            sinkB = new StringSink();
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return toSink(rec, sinkA);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return toSink(rec, sinkB);
        }

        @Override
        public int getStrLen(Record rec) {
            long value = arg.getTimestamp(rec);
            if (value != Numbers.LONG_NULL) {
                sinkA.clear();
                toSink(value, sinkA);
                return sinkA.length();
            }
            return -1;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("to_str(").val(arg).val(')');
        }

        @Nullable
        private CharSequence toSink(Record rec, StringSink sink) {
            final long value = arg.getTimestamp(rec);
            if (value != Numbers.LONG_NULL) {
                sink.clear();
                toSink(value, sink);
                return sink;
            }
            return null;
        }

        private void toSink(long value, Utf16Sink sink) {
            format.format(value, locale, "Z", sink);
        }
    }
}
