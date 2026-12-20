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

package io.questdb.griffin.engine.functions.bool;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class InSymbolCursorFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final BoundExpression valueExpr = args.getQuick(0);
        final BoundExpression cursorExpr = args.getQuick(1);
        final int zeroColumnType;
        if (cursorExpr instanceof CursorExpression cursor) {
            final OutputSchema output = cursor.getPlan().getOutput();
            if (output.getColumnCount() == 0) {
                throw SqlException.$(argPositions.getQuick(1), "select must provide exactly one column");
            }
            zeroColumnType = output.getColumnType(0);
        } else {
            zeroColumnType = ColumnType.NULL;
        }
        validateCursorColumn(1, zeroColumnType, position);
        if (ColumnType.isNull(zeroColumnType)
                && valueExpr instanceof ConstantExpression valConst && valConst.isNull()
                && cursorExpr.isConstant()) {
            return bindContext.nextConstant().ofBoolean(true, position);
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.BOOLEAN;
    }

    @Override
    public String getSignature() {
        return "in(KC)";
    }

    @Override
    public SymbolRead getSymbolReadBound(@Transient ObjList<BoundExpression> args) {
        return SymbolRead.KEY_OR_TEXT;
    }

    @Override
    public boolean isMembershipTest() {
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
        final Function valueFunction = args.getQuick(0);
        final Function cursorFunction = args.getQuick(1);

        final int zeroColumnType = !cursorFunction.isNullConstant()
                ? cursorFunction.getRecordCursorFactory().getMetadata().getColumnType(0)
                : ColumnType.NULL;
        validateCursorColumn(1, zeroColumnType, position);
        if (ColumnType.isNull(zeroColumnType)) {
            // only NULL matches a column of NULLs, and only when the sub-query returns a row; a NULL constant in place
            // of the sub-query is one NULL
            if (valueFunction.isNullConstant() && cursorFunction.isConstant()) {
                Misc.freeObjList(args);
                return BooleanConstant.TRUE;
            }
            if (valueFunction instanceof SymbolFunction symbolFunction && symbolFunction.isSymbolTableStatic()) {
                return new SymbolInNullCursorFunc(symbolFunction, cursorFunction);
            }
            return new StrInNullCursorFunc(valueFunction, cursorFunction);
        }

        // use first column to create list of values (over multiple records)
        final Record.CharSequenceFunction func = switch (ColumnType.tagOf(zeroColumnType)) {
            case ColumnType.STRING -> Record.GET_STR;
            case ColumnType.SYMBOL -> Record.GET_SYM;
            default -> Record.GET_VARCHAR;
        };

        if (valueFunction.isNullConstant()) {
            Misc.free(valueFunction);
            return new StrInCursorFunc(NullConstant.NULL, cursorFunction, func);
        }

        if (valueFunction instanceof SymbolFunction symbolFunction && symbolFunction.isSymbolTableStatic()) {
            return new SymbolInCursorFunc(symbolFunction, cursorFunction, func);
        }
        return new StrInCursorFunc(valueFunction, cursorFunction, func);
    }

    /**
     * Rejects a sub-query whose first column holds no text. The index, LATEST ON and the function read the column as
     * text, and only NULL matches a column of untyped NULLs.
     */
    @Override
    public void validateCursorColumn(int argIndex, int columnType, int position) throws SqlException {
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.NULL -> {
            }
            default -> throw SqlException.position(position)
                    .put("supported column types are VARCHAR, SYMBOL and STRING, found: ")
                    .put(ColumnType.nameOf(columnType));
        }
    }

    public static class StrInCursorFunc extends BooleanFunction implements BinaryFunction {
        private final Function cursorArg;
        private final Record.CharSequenceFunction func;
        private final StringSink sink = new StringSink();
        private final Function valueArg;
        private final CharSequenceHashSet valueSet = new CharSequenceHashSet();
        private boolean isStateInherited = false;
        private boolean isStateShared = false;

        public StrInCursorFunc(Function valueArg, Function cursorArg, Record.CharSequenceFunction func) {
            this.valueArg = valueArg;
            this.cursorArg = cursorArg;
            this.func = func;
            cursorArg.markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            return valueSet.contains(valueArg.getSymbol(rec));
        }

        @Override
        public Function getLeft() {
            return valueArg;
        }

        @Override
        public Function getRight() {
            return cursorArg;
        }

        @TestOnly
        public CharSequenceHashSet getValueSet() {
            return valueSet;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            valueArg.init(symbolTableSource, executionContext);
            cursorArg.init(symbolTableSource, executionContext);

            if (isStateInherited) {
                return;
            }

            isStateShared = false;
            // Each run copies its values afresh. Carrying the previous run's Strings over would take a
            // second set, sized for the largest subquery result and kept for the life of the cached factory.
            valueSet.clear();

            RecordCursorFactory factory = cursorArg.getRecordCursorFactory();
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                final Record record = cursor.getRecord();
                sink.clear();
                while (cursor.hasNext()) {
                    CharSequence value = func.get(record, 0, sink);
                    if (value == null) {
                        valueSet.addNull();
                    } else {
                        int toIndex = valueSet.keyIndex(value);
                        if (toIndex > -1) {
                            // addAt() stores an immutable copy of the flyweight
                            valueSet.addAt(toIndex, value);
                        }
                    }
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return valueArg.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof StrInCursorFunc thatF) {
                thatF.valueSet.clear();
                thatF.valueSet.addAll(valueSet);
                thatF.isStateInherited = this.isStateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(valueArg).val(" in ").val(cursorArg);
            if (isStateShared) {
                sink.val(" [state-shared]");
            }
        }
    }

    /**
     * A value IN a sub-query of a NULL column, which holds NULL once the sub-query returns a row and nothing when it
     * returns none.
     */
    private abstract static class InNullCursorFunc extends BooleanFunction implements BinaryFunction {
        protected final Function valueArg;
        private final Function cursorArg;
        private boolean hasNull;
        private boolean isStateInherited;
        private boolean isStateShared;

        private InNullCursorFunc(Function valueArg, Function cursorArg) {
            this.valueArg = valueArg;
            this.cursorArg = cursorArg;
            this.hasNull = cursorArg.isNullConstant();
        }

        @Override
        public boolean getBool(Record rec) {
            return hasNull && isNull(rec);
        }

        @Override
        public Function getLeft() {
            return valueArg;
        }

        @Override
        public Function getRight() {
            return cursorArg;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            valueArg.init(symbolTableSource, executionContext);
            cursorArg.init(symbolTableSource, executionContext);
            if (isStateInherited || cursorArg.isNullConstant()) {
                return;
            }
            isStateShared = false;
            try (RecordCursor cursor = cursorArg.getRecordCursorFactory().getCursor(executionContext)) {
                hasNull = cursor.hasNext();
            }
        }

        @Override
        public boolean isThreadSafe() {
            return valueArg.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof InNullCursorFunc thatF) {
                thatF.hasNull = hasNull;
                thatF.isStateInherited = isStateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(valueArg).val(" in ").val(cursorArg);
            if (isStateShared) {
                sink.val(" [state-shared]");
            }
        }

        protected abstract boolean isNull(Record rec);
    }

    private static class StrInNullCursorFunc extends InNullCursorFunc {

        public StrInNullCursorFunc(Function valueArg, Function cursorArg) {
            super(valueArg, cursorArg);
        }

        @Override
        protected boolean isNull(Record rec) {
            return valueArg.getSymbol(rec) == null;
        }
    }

    private static class SymbolInCursorFunc extends BooleanFunction implements BinaryFunction {
        private final Function cursorArg;
        private final Record.CharSequenceFunction func;
        private final IntHashSet symbolKeys = new IntHashSet();
        private final SymbolFunction valueArg;
        private boolean stateInherited = false;
        private boolean stateShared = false;

        public SymbolInCursorFunc(SymbolFunction valueArg, Function cursorArg, Record.CharSequenceFunction func) {
            this.valueArg = valueArg;
            this.cursorArg = cursorArg;
            this.func = func;
            cursorArg.markShareableWithWorkers();
        }

        @Override
        public boolean getBool(Record rec) {
            return symbolKeys.keyIndex(valueArg.getInt(rec) + 1) < 0;
        }

        @Override
        public Function getLeft() {
            return valueArg;
        }

        @Override
        public Function getRight() {
            return cursorArg;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            valueArg.init(symbolTableSource, executionContext);
            cursorArg.init(symbolTableSource, executionContext);
            if (stateInherited) {
                return;
            }
            stateShared = false;
            symbolKeys.clear();
            RecordCursorFactory factory = cursorArg.getRecordCursorFactory();
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                final StaticSymbolTable symbolTable = valueArg.getStaticSymbolTable();
                assert symbolTable != null;
                final Record record = cursor.getRecord();
                StringSink sink = Misc.getThreadLocalSink();
                while (cursor.hasNext()) {
                    int key = symbolTable.keyOf(func.get(record, 0, sink));
                    if (key != SymbolTable.VALUE_NOT_FOUND) {
                        symbolKeys.add(key + 1);
                    }
                }
            }
        }

        @Override
        public boolean isThreadSafe() {
            return valueArg.isThreadSafe();
        }

        @Override
        public void offerStateTo(Function that) {
            if (that instanceof SymbolInCursorFunc thatF) {
                thatF.symbolKeys.clear();
                thatF.symbolKeys.addAll(symbolKeys);
                thatF.stateInherited = this.stateShared = true;
            }
            BinaryFunction.super.offerStateTo(that);
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.val(valueArg).val(" in ").val(cursorArg);
            if (stateShared) {
                sink.val(" [state-shared]");
            }
        }
    }

    private static class SymbolInNullCursorFunc extends InNullCursorFunc {

        public SymbolInNullCursorFunc(Function valueArg, Function cursorArg) {
            super(valueArg, cursorArg);
        }

        @Override
        protected boolean isNull(Record rec) {
            return valueArg.getInt(rec) == SymbolTable.VALUE_IS_NULL;
        }
    }
}
