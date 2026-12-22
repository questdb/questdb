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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DateFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateFormat;
import io.questdb.std.datetime.DateLocale;
import io.questdb.std.datetime.millitime.DateFormatFactory;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class VarcharToDateFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final CharSequence pattern = ((ConstantExpression) args.getQuick(1)).getStr();
        if (pattern == null) {
            throw SqlException.$(argPositions.getQuick(1), "pattern is required");
        }
        DateFormatFactory.INSTANCE.get(pattern);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DATE;
    }

    @Override
    public String getSignature() {
        return "to_date(Øs)";
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final Function arg = args.getQuick(0);
        final CharSequence pattern = args.getQuick(1).getStrA(null);
        if (pattern == null) {
            throw SqlException.$(argPositions.getQuick(1), "pattern is required");
        }
        DateLocale defaultDateLocale = configuration.getDefaultDateLocale();
        final DateFormat dateFormat = DateFormatFactory.INSTANCE.get(pattern);
        if (VarcharDateFunctionUtils.isAsciiOnlyPattern(pattern)) {
            Misc.free(args.getQuick(1));
            return new ToAsciiDateFunction(arg, dateFormat, defaultDateLocale, pattern);
        }
        Misc.free(args.getQuick(1));
        return new ToUtf8DateFunction(arg, dateFormat, defaultDateLocale, pattern);
    }

    private static class ToAsciiDateFunction extends DateFunction implements UnaryFunction {

        protected final Function arg;
        protected final DateFormat dateFormat;
        protected final DateLocale locale;
        protected final CharSequence pattern;

        public ToAsciiDateFunction(Function arg, DateFormat dateFormat, DateLocale locale, CharSequence pattern) {
            this.arg = arg;
            this.dateFormat = dateFormat;
            this.locale = locale;
            this.pattern = pattern;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getOwnComplexity() {
            return COMPLEXITY_STRING_OP;
        }

        @Override
        public long getDate(Record rec) {
            Utf8Sequence value = arg.getVarcharA(rec);
            try {
                if (value != null) {
                    return dateFormat.parse(value.asAsciiCharSequence(), locale);
                }
            } catch (NumericException ignore) {
            }
            return Numbers.LONG_NULL;
        }

        @Override
        public boolean isThreadSafe() {
            return VarcharDateFunctionUtils.isVarcharGetterThreadSafe(arg);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("to_date(").val(arg).val(',').val(pattern).val(')');
        }
    }

    private static final class ToUtf8DateFunction extends ToAsciiDateFunction {
        private ToUtf8DateFunction(Function arg, DateFormat dateFormat, DateLocale locale, CharSequence pattern) {
            super(arg, dateFormat, locale, pattern);
        }

        @Override
        public long getDate(Record rec) {
            return VarcharDateFunctionUtils.parse(arg.getVarcharA(rec), dateFormat, locale);
        }
    }
}
