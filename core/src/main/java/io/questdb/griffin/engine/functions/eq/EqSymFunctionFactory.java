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

package io.questdb.griffin.engine.functions.eq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.DirectIntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class EqSymFunctionFactory implements FunctionFactory {

    /**
     * NULL equals NULL and no other value.
     */
    @Override
    public int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.equality(argValues);
    }

    @Override
    public String getSignature() {
        return "=(KK)";
    }

    @Override
    public boolean isBoolean() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) {
        final Function leftFunc = args.getQuick(0);
        final Function rightFunc = args.getQuick(1);
        if (isSymbolTableStatic(leftFunc) && isSymbolTableStatic(rightFunc)) {
            return new Func(leftFunc, rightFunc);
        }
        // SYMBOL cannot be constant, so we can't use any of the half-constant functions
        return new EqSymStrFunctionFactory.Func(leftFunc, rightFunc);
    }

    private static boolean isSymbolTableStatic(Function symFunc) {
        return ((SymbolFunction) symFunc).isSymbolTableStatic();
    }

    public static class Func extends AbstractEqBinaryFunction {
        // Lookup hash table for lazy matching key caching
        private final DirectIntIntHashMap lookupCache;
        private StaticSymbolTable leftTable;
        private SymbolTable leftView;
        private StaticSymbolTable rightTable;

        public Func(Function left, Function right) {
            super(left, right);
            // use zero as the no-key value to speed up zeroing the hash table
            this.lookupCache = new DirectIntIntHashMap(16, 0.7, 0, StaticSymbolTable.VALUE_IS_NULL, MemoryTag.NATIVE_UNORDERED_MAP);
        }

        @Override
        public void close() {
            Misc.free(lookupCache);
            leftView = Misc.freeIfCloseable(leftView);
            super.close();
        }

        @Override
        public void cursorClosed() {
            super.cursorClosed();
            lookupCache.restoreInitialCapacity();
        }

        @Override
        public boolean getBool(Record rec) {
            // important to compare A and B strings in case
            // these are columns of the same record
            // records have re-usable character sequences
            final int leftKey = left.getInt(rec);
            final int rightKey = right.getInt(rec);

            // NULL matches only NULL. Don't consult the right table's null flag: an outer join
            // null-extends rows of a table that stores no NULL, including an empty table, and
            // lag()/lead() mint a NULL key for a missing neighbor.
            if (leftKey == StaticSymbolTable.VALUE_IS_NULL) {
                return negated != (rightKey == StaticSymbolTable.VALUE_IS_NULL);
            }

            // take the key + 1, so that zero is not possible
            final long index = lookupCache.keyIndex(leftKey + 1);
            final int matchingRightKey;
            if (index < 0) {
                matchingRightKey = lookupCache.valueAt(index);
            } else {
                final CharSequence leftSym = leftView != null ? leftView.valueOfOnce(leftKey) : leftTable.valueOf(leftKey);
                matchingRightKey = rightTable.keyOf(leftSym);
                lookupCache.putAt(index, leftKey + 1, matchingRightKey);
            }

            return negated != (rightKey == matchingRightKey);
        }

        /**
         * Returns the view that this function reads left values through.
         */
        @TestOnly
        public @Nullable SymbolTable getLeftView() {
            return leftView;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            this.leftTable = ((SymbolFunction) left).getStaticSymbolTable();
            if (!SymbolMapReaderImpl.isViewOfSameReader(leftView, leftTable)) {
                leftView = Misc.freeIfCloseable(leftView);
                leftView = ((SymbolFunction) left).newSymbolTable();
            }
            this.rightTable = ((SymbolFunction) right).getStaticSymbolTable();
            lookupCache.restoreInitialCapacity();
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }
    }
}
