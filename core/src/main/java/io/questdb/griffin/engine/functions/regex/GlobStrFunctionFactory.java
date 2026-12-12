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

package io.questdb.griffin.engine.functions.regex;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.catalogue.GlobFilesFunctionFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

public class GlobStrFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final CharSequence globPattern = ((ConstantExpression) args.getQuick(1)).getStr();
        if (globPattern == null || globPattern.isEmpty()) {
            throw SqlException.$(argPositions.getQuick(1), "glob pattern must not be null or empty");
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    /**
     * No NULL argument satisfies it.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.falseOnNull(argValues);
    }

    @Override
    public String getSignature() {
        return "glob(Ss)";
    }

    @Override
    public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final Function value = args.getQuick(0);
        final Function pattern = args.getQuick(1);
        final Utf8Sequence globPattern = pattern.getVarcharA(null);
        if (globPattern == null || globPattern.size() == 0) {
            throw SqlException.$(argPositions.get(1), "glob pattern must not be null or empty");
        }

        return new GlobStrFunction(value, pattern, globPattern);
    }

    static class GlobStrFunction extends BooleanFunction implements BinaryFunction {
        private final Utf8Sequence pattern;
        private final Function patternFunc;
        private final Function value;


        public GlobStrFunction(Function value, Function patternFunc, Utf8Sequence pattern) {
            this.value = value;
            this.pattern = pattern;
            this.patternFunc = patternFunc;
        }

        @Override
        public boolean getBool(Record rec) {
            Utf8Sequence name = value.getVarcharA(rec);
            if (name == null) {
                return false;
            }
            return GlobFilesFunctionFactory.globMatch(name, pattern, 0, pattern.size());
        }

        public Function getLeft() {
            return value;
        }

        public Function getRight() {
            return patternFunc;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(value).val(" glob ").val(pattern);
        }
    }
}
