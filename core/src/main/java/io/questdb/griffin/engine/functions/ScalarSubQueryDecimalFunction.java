/*******************************************************************************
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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The value of a scalar sub-query whose one column is a DECIMAL, read once per execution: NULL when the sub-query
 * yields no row, and an error when it yields more than one, see {@link ScalarSubQueryUtils#assertNoMoreRows}. The
 * function has the type of the column, so it serves the getter of that type's storage width only, as every DECIMAL
 * function does.
 */
public final class ScalarSubQueryDecimalFunction extends DecimalFunction {
    private final RecordCursorFactory factory;
    private final int position;
    private final Decimal128 value128 = new Decimal128();
    private final Decimal256 value256 = new Decimal256();
    private Function cursorFunction;
    private boolean isStateInherited;
    // the batch open whose waiting step read the value, which keeps it for the step that runs again after a wait
    private @Nullable BatchOpen readOpen;
    private long readOpenGeneration;
    // the value of a DECIMAL that fits a long, that is DECIMAL8 to DECIMAL64
    private long value64;

    public ScalarSubQueryDecimalFunction(Function cursorFunction, int position, int type) {
        super(type);
        this.cursorFunction = cursorFunction;
        this.factory = cursorFunction.getRecordCursorFactory();
        this.position = position;
        assert factory != null && factory.getMetadata().getColumnCount() == 1 && factory.getMetadata().getColumnType(0) == type;
        setNull();
    }

    @Override
    public void close() {
        cursorFunction = Misc.free(cursorFunction);
    }

    @Override
    public void cursorClosed() {
        readOpen = null;
        cursorFunction.cursorClosed();
    }

    @Override
    public void getDecimal128(Record rec, Decimal128 sink) {
        sink.copyFrom(value128);
    }

    @Override
    public short getDecimal16(Record rec) {
        return (short) value64;
    }

    @Override
    public void getDecimal256(Record rec, Decimal256 sink) {
        sink.copyFrom(value256);
    }

    @Override
    public int getDecimal32(Record rec) {
        return (int) value64;
    }

    @Override
    public long getDecimal64(Record rec) {
        return value64;
    }

    @Override
    public byte getDecimal8(Record rec) {
        return (byte) value64;
    }

    @Override
    public int getOwnComplexity() {
        return cursorFunction.getComplexity();
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        final BatchOpen open = BatchOpen.current();
        if (isStateInherited || open != null && open == readOpen && open.getGeneration() == readOpenGeneration) {
            return;
        }
        cursorFunction.init(symbolTableSource, executionContext);
        // in a waiting step of a batch open the sub-query's own open completes first, under that open
        try (RecordCursor cursor = BatchOpen.openSubquery(factory, executionContext)) {
            if (cursor.hasNext()) {
                read(cursor.getRecord());
                ScalarSubQueryUtils.assertNoMoreRows(cursor, position);
            } else {
                setNull();
            }
        }
        readOpen = open;
        readOpenGeneration = open != null ? open.getGeneration() : 0;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    // The generator evaluates a sub-query at most once per execution and shares its rows between consumers.
    @Override
    public boolean isStableWithinExecution() {
        return true;
    }

    @Override
    public boolean isThreadSafe() {
        // init() evaluates the sub-query once on the owner thread before workers start; a getter reads the value only
        return true;
    }

    @Override
    public void offerStateTo(Function that) {
        // state moves only between clones compiled from the same expression, so the clone has this function's class
        assert that instanceof ScalarSubQueryDecimalFunction : "state offered to a function of another expression";
        final ScalarSubQueryDecimalFunction clone = (ScalarSubQueryDecimalFunction) that;
        clone.value64 = value64;
        clone.value128.copyFrom(value128);
        clone.value256.copyFrom(value256);
        clone.isStateInherited = true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(cursorFunction);
    }

    private void read(Record record) {
        switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> value64 = record.getDecimal8(0);
            case ColumnType.DECIMAL16 -> value64 = record.getDecimal16(0);
            case ColumnType.DECIMAL32 -> value64 = record.getDecimal32(0);
            case ColumnType.DECIMAL64 -> value64 = record.getDecimal64(0);
            case ColumnType.DECIMAL128 -> record.getDecimal128(0, value128);
            default -> record.getDecimal256(0, value256);
        }
    }

    private void setNull() {
        switch (ColumnType.tagOf(type)) {
            case ColumnType.DECIMAL8 -> value64 = Decimals.DECIMAL8_NULL;
            case ColumnType.DECIMAL16 -> value64 = Decimals.DECIMAL16_NULL;
            case ColumnType.DECIMAL32 -> value64 = Decimals.DECIMAL32_NULL;
            case ColumnType.DECIMAL64 -> value64 = Decimals.DECIMAL64_NULL;
            case ColumnType.DECIMAL128 -> value128.ofRawNull();
            default -> value256.ofRawNull();
        }
    }
}
