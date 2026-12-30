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

import io.questdb.griffin.batch.expr.NativeExecutionLowering;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.ObjList;

/**
 * The dictionary of a SYMBOL column whose keys a Java function or cursor assigns. The dictionary of such a function
 * serves one thread, see {@link SymbolFunction#newSymbolTable()}, but the rows of an operator go on to drivers that read
 * them while the operator computes the next ones. The operator therefore gives the rows of a batch the keys that their
 * texts have here before it publishes them, see {@link #rekey}. Every thread can read this dictionary, through a table
 * of its own, until the execution ends.
 */
public final class RekeyedSymbols extends CastStrToSymbolFunctionFactory.Func {
    private SymbolTable source;

    private RekeyedSymbols() {
        super(StrConstant.NULL);
    }

    /**
     * The operator computes the key of each row, and a key has its text without the row.
     */
    @Override
    public boolean supportsKeyValueAccess() {
        return true;
    }

    /**
     * Opens the dictionary of column {@code column} for the keys of {@code source}. The operator keeps the dictionaries
     * of its columns in {@code columns} from one execution to the next, and frees them as it closes.
     */
    static RekeyedSymbols open(ObjList<RekeyedSymbols> columns, int column, SymbolTable source, SqlExecutionContext executionContext) throws SqlException {
        RekeyedSymbols symbols = columns.getQuiet(column);
        if (symbols == null) {
            symbols = new RekeyedSymbols();
            columns.extendAndSet(column, symbols);
        }
        symbols.init(null, executionContext);
        symbols.source = source;
        return symbols;
    }

    /**
     * Replaces the keys that the source of column {@code column} assigned to the rows in {@code buffer}, where the
     * operator opened a dictionary for the column in {@code columns}.
     */
    static void rekey(ObjList<RekeyedSymbols> columns, int column, ColumnBuffer buffer) {
        final RekeyedSymbols symbols = columns.getQuiet(column);
        if (symbols != null) {
            buffer.translateKeys(symbols.source, symbols);
        }
    }

    /**
     * Wraps a host/unlowered dynamic {@link SymbolFunction} with a native multi-reader dictionary so downstream
     * drivers can resolve keys concurrently while rows still arrive, without calling {@link SymbolFunction#newSymbolTable()}
     * before {@link Function#init}.
     */
    public static Function wrapDynamic(BoundExpression expression, Function function) {
        if (function instanceof SymbolFunction symbol && !symbol.isSymbolTableStatic()
                && !(symbol instanceof CastStrToSymbolFunctionFactory.Func)
                && expression instanceof FunctionExpression call
                && NativeExecutionLowering.isHostFactory(call.getOverload().getImplementation())) {
            return new DynamicSymbol(symbol, expression.getPosition());
        }
        return function;
    }

    private static final class DynamicSymbol extends CastStrToSymbolFunctionFactory.Func {
        private final SymbolFunction delegate;

        private DynamicSymbol(SymbolFunction delegate, int position) {
            super(delegate, position);
            this.delegate = delegate;
        }

        @Override
        public void cursorClosed() {
            delegate.cursorClosed();
        }

        @Override
        public int getComplexity() {
            return delegate.getComplexity();
        }

        @Override
        public int getInt(Record rec) {
            return intern(delegate.getSymbol(rec));
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return delegate.getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return delegate.getSymbolB(rec);
        }

        @Override
        public boolean isNonDeterministic() {
            return delegate.isNonDeterministic();
        }

        @Override
        public boolean isRandom() {
            return delegate.isRandom();
        }

        @Override
        public boolean supportsKeyValueAccess() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            delegate.toPlan(sink);
        }

        @Override
        public void toTop() {
            delegate.toTop();
        }
    }
}
