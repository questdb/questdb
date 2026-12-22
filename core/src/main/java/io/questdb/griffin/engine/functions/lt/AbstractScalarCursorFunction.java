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

package io.questdb.griffin.engine.functions.lt;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.ComparisonFunction;
import io.questdb.griffin.engine.functions.ScalarCursorPredicate;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import org.jetbrains.annotations.Nullable;

/**
 * Base of the cursor-comparison functions ({@code col < (select ...)},
 * {@code col > (select ...)} and their negations). Owns the cold lifecycle shared by every typed
 * variant:
 * <ul>
 *     <li>executing the scalar sub-query once per query execution and caching its value as a typed scalar (via {@link #readValue});</li>
 *     <li>enforcing the single-row cardinality of the sub-query
 *     ({@link ScalarSubQueryUtils#assertNoMoreRows});</li>
 *     <li>donating the cached scalar to per-worker clones ({@link #offerStateTo}) so the sub-query
 *     never re-executes per worker;</li>
 *     <li>rendering the execution plan, including the {@code [thread-safe]} and
 *     {@code [state-shared]} markers.</li>
 * </ul>
 * The per-row {@link #getBool(Record)} stays specialized in the concrete subclasses, so the hot
 * path is unaffected by this sharing.
 */
public abstract class AbstractScalarCursorFunction extends ComparisonFunction implements BinaryFunction, ScalarCursorPredicate {
    protected final Function leftFunc;
    private final RecordCursorFactory factory;
    private final Function rightFunc;
    private final int rightPos;
    private boolean stateInherited = false;
    private boolean stateShared = false;

    protected AbstractScalarCursorFunction(RecordCursorFactory factory, Function leftFunc, Function rightFunc, int rightPos) {
        this.factory = factory;
        this.leftFunc = leftFunc;
        this.rightFunc = rightFunc;
        this.rightPos = rightPos;
        rightFunc.markShareableWithWorkers();
    }

    @Override
    public Function getLeft() {
        return leftFunc;
    }

    @Override
    public Function getRight() {
        return rightFunc;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        ScalarCursorPredicate.super.init(symbolTableSource, executionContext);
    }

    @Override
    public boolean isThreadSafe() {
        return leftFunc.isThreadSafe();
    }

    @Override
    public void offerStateTo(Function that) {
        // state moves only between clones compiled from the same expression, which are always
        // instances of the same concrete class
        if (getClass() == that.getClass()) {
            final AbstractScalarCursorFunction thatF = (AbstractScalarCursorFunction) that;
            donateValueTo(thatF);
            thatF.stateInherited = this.stateShared = true;
        }
        BinaryFunction.super.offerStateTo(that);
    }

    @Override
    public @Nullable RecordCursor openScalar(int index, SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        BinaryFunction.super.init(symbolTableSource, executionContext);
        if (stateInherited) {
            return null;
        }
        stateShared = false;
        return factory.getCursor(executionContext);
    }

    @Override
    public int getScalarPosition(int index) {
        return rightPos;
    }

    @Override
    public void readScalarValue(int index, @Nullable Record record) throws SqlException {
        if (record == null) {
            setNullValue();
        } else {
            readValue(record);
        }
    }

    @Override
    protected void toComparisonPlan(PlanSink sink) {
        sink.val(leftFunc);
        if (leftFunc.isThreadSafe()) {
            sink.val(" [thread-safe]");
        }
        if (negated) {
            sink.val(negatedOperator());
        } else {
            sink.val(operator());
        }
        sink.val(rightFunc);
        if (stateShared) {
            sink.val(" [state-shared]");
        }
    }

    /**
     * Copies the cached typed scalar into {@code that}, which is guaranteed to be an instance of
     * the same concrete class.
     */
    protected abstract void donateValueTo(AbstractScalarCursorFunction that);

    /**
     * Plan token of the negated operator, for example {@code " >= "} for a {@code <} function.
     */
    protected abstract String negatedOperator();

    /**
     * Plan token of the operator, for example {@code " < "}.
     */
    protected abstract String operator();

    /**
     * Reads the sub-query scalar from the first cursor row into the typed cache field.
     */
    protected abstract void readValue(Record record) throws SqlException;

    /**
     * Caches the typed null value (empty sub-query); the predicate then follows QuestDB's
     * sentinel-null convention: strict comparisons match no rows, while the negated inclusive
     * forms ({@code >=}, {@code <=}) match rows whose left operand is also null (null equals
     * null).
     */
    protected abstract void setNullValue();
}
