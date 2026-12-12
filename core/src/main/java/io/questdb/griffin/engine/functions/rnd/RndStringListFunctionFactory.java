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

package io.questdb.griffin.engine.functions.rnd;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Transient;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.Nullable;

public class RndStringListFunctionFactory implements FunctionFactory {
    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args != null) {
            validateBoundConstants(args, argPositions);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.STRING;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return "rnd_str(V)";
    }

    @Override
    public boolean isRandom() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (args == null) {
            return new RndStrFunction(3, 10, 1);
        }

        final ObjList<String> symbols = new ObjList<>(args.size());
        copyConstants(args, argPositions, symbols);
        Misc.freeObjList(args);
        return new Func(symbols);
    }

    static void copyConstants(
            ObjList<Function> args,
            IntList argPositions,
            ObjList<String> symbols
    ) throws SqlException {
        for (int i = 0, n = args.size(); i < n; i++) {
            final Function f = args.getQuick(i);
            if (f.isConstant()) {
                final int typeTag = ColumnType.tagOf(f.getType());
                if (typeTag == ColumnType.STRING || typeTag == ColumnType.NULL) {
                    symbols.add(Chars.toString(f.getStrA(null)));
                    continue;
                }
                if (typeTag == ColumnType.CHAR) {
                    symbols.add(String.valueOf(f.getChar(null)));
                    continue;
                }
            }
            throw SqlException.$(argPositions.getQuick(i), "STRING constant expected");
        }
    }

    static void validateBoundConstants(ObjList<BoundExpression> args, IntList argPositions) throws SqlException {
        for (int i = 0, n = args.size(); i < n; i++) {
            final BoundExpression arg = args.getQuick(i);
            if (arg instanceof ConstantExpression) {
                final int typeTag = ColumnType.tagOf(arg.getDataType());
                if (typeTag == ColumnType.STRING || typeTag == ColumnType.NULL || typeTag == ColumnType.CHAR) {
                    continue;
                }
            }
            throw SqlException.$(argPositions.getQuick(i), "STRING constant expected");
        }
    }

    private static final class Func extends StrFunction implements Function {
        private final int count;
        private final ObjList<String> symbols;
        private Rnd rnd;

        public Func(ObjList<String> symbols) {
            this.symbols = symbols;
            this.count = symbols.size();
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return symbols.getQuick(rnd.nextPositiveInt() % count);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return getStrA(rec);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            this.rnd = executionContext.getRandom();
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isRandom() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("rnd_str(").val((Sinkable) symbols).val(')');
        }
    }
}
