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
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.Nullable;

public class ListFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "no arguments provided");
        }
        RndStringListFunctionFactory.validateBoundConstants(args, argPositions);
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.SYMBOL;
    }

    @Override
    public Constness getConstness() {
        return Constness.ROW;
    }

    @Override
    public String getSignature() {
        return "list(V)";
    }

    @Override
    public boolean isNonDeterministic() {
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
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "no arguments provided");
        }
        final ObjList<String> symbols = new ObjList<>(args.size());
        RndStringListFunctionFactory.copyConstants(args, argPositions, symbols);
        Misc.freeObjList(args);
        return new Func(symbols);
    }

    private static final class Func extends SymbolFunction implements Function {
        private final int count;
        private final ObjList<String> symbols;
        private int position = 0;

        public Func(ObjList<String> symbols) {
            this.symbols = symbols;
            this.count = symbols.size();
        }

        @Override
        public int getInt(Record rec) {
            final int key = next();
            return symbols.getQuick(key) == null ? SymbolTable.VALUE_IS_NULL : key;
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return symbols.getQuick(next());
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return getSymbol(rec);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            position = 0;
        }

        @Override
        public boolean isNonDeterministic() {
            return true;
        }

        @Override
        public boolean isSymbolTableStatic() {
            return false;
        }

        @Override
        public boolean shouldMemoize() {
            // Every accessor advances the cycle, so getInt() and getSymbol() on one row are two
            // separate draws. Any consumer that reads both - an all-symbol UNION re-symbolises the
            // column and then resolves a key against the row's own text - would otherwise see the
            // key and the text describe different values. Memoizing pins one draw per row.
            return true;
        }

        @Override
        public boolean supportsKeyValueAccess() {
            // The dictionary is a fixed list built once per cursor, so getInt() returns an index
            // for a value, or VALUE_IS_NULL for a null slot, and valueOf() resolves it without
            // touching text. A key consumer (QWP egress) should therefore take the key path and
            // encode each distinct value once, not once per row.
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val("list(").val((Sinkable) symbols).val(')');
        }

        @Override
        public CharSequence valueBOf(int key) {
            return valueOf(key);
        }

        @Override
        public CharSequence valueOf(int symbolKey) {
            // Non-null keys are raw indexes into symbols, so valueOf indexes them directly.
            // Routing through TableUtils.toIndexKey assumed a leading null slot that this list
            // does not have, which returned the following value for every key and ran off the end
            // of the list on the last one.
            return symbolKey > -1 ? symbols.getQuick(symbolKey) : null;
        }

        private int next() {
            return position++ % count;
        }
    }
}
