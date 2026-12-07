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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class CursorFunction implements Function {
    private final RecordCursorFactory factory;
    private final boolean ownsFactory;
    private final @Nullable IQueryModel queryModel;
    private boolean isShareableWithWorkers;

    public CursorFunction(RecordCursorFactory factory) {
        this(factory, null, true);
    }

    public CursorFunction(RecordCursorFactory factory, @Nullable IQueryModel queryModel) {
        this(factory, queryModel, true);
    }

    private CursorFunction(RecordCursorFactory factory, @Nullable IQueryModel queryModel, boolean ownsFactory) {
        this.factory = factory;
        this.queryModel = queryModel;
        this.ownsFactory = ownsFactory;
    }

    /**
     * Wraps a sub-query factory already owned by the query's owner function so a per-worker clone
     * can satisfy compile-time metadata and type checks without recompiling the sub-query or
     * double-closing the factory. Callers must only create borrowed instances for consumers that
     * transfer evaluated state from the owner via {@link Function#offerStateTo(Function)} before
     * worker initialization and never execute the factory from worker clones.
     */
    public static CursorFunction borrowed(RecordCursorFactory factory, @Nullable IQueryModel queryModel) {
        return new CursorFunction(factory, queryModel, false);
    }

    /**
     * Marks a {@link CursorFunction} as safe for per-worker clones to borrow without recompiling
     * its sub-query. Consumers call this only when they execute the factory solely on the owner
     * instance during {@code init()} and donate the evaluated result to worker clones through
     * {@link Function#offerStateTo(Function)}.
     */
    public static void markShareable(Function function) {
        if (function instanceof CursorFunction cursorFunction) {
            cursorFunction.isShareableWithWorkers = true;
        }
    }

    @Override
    public void close() {
        if (ownsFactory) {
            factory.close();
        }
    }

    @Override
    public int getOwnComplexity() {
        return COMPLEXITY_SUBQUERY;
    }

    @Override
    public ArrayView getArray(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final BinarySequence getBin(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getBinLen(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final boolean getBool(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final byte getByte(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public char getChar(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final long getDate(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final void getDecimal128(Record rec, Decimal128 sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final short getDecimal16(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final void getDecimal256(Record rec, Decimal256 sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getDecimal32(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final long getDecimal64(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final byte getDecimal8(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final double getDouble(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final float getFloat(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public byte getGeoByte(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getGeoInt(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getGeoLong(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public short getGeoShort(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getIPv4(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getInt(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public @NotNull Interval getInterval(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final long getLong(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getLong128Hi(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long getLong128Lo(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void getLong256(Record rec, CharSink<?> sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Long256 getLong256A(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Long256 getLong256B(Record rec) {
        throw new UnsupportedOperationException();
    }

    public @Nullable IQueryModel getQueryModel() {
        return queryModel;
    }

    @Override
    public RecordCursorFactory getRecordCursorFactory() {
        return factory;
    }

    public boolean isShareableWithWorkers() {
        return isShareableWithWorkers && queryModel != null;
    }

    // Deliberately does NOT override isNonDeterministic(). RecordCursorFactory#isNonDeterministic()
    // is a fail-safe optimizer hint defaulting to true, while Function#isNonDeterministic() is a
    // fail-open legality flag defaulting to false and is read by the materialized-view guard in
    // FunctionParser. Delegating across that polarity boundary makes BinaryFunction OR the fail-safe
    // true up through any enclosing operator, so `n > (SELECT count() FROM t)` gets rejected with
    // "non-deterministic function: >". Consumers that genuinely need the factory's determinism hold
    // their own factory reference (see ScalarSubQueryTimestampFunction) and read it directly.

    // Stability is only ever used to *disable* optimizations, so the fail-safe direction is correct
    // here and this delegation is safe.
    @Override
    public boolean isStableWithinExecution() {
        return factory.isStableWithinExecution();
    }

    @Override
    public final short getShort(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final CharSequence getStrA(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final CharSequence getStrB(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getStrLen(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final CharSequence getSymbol(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public CharSequence getSymbolB(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final long getTimestamp(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getType() {
        return ColumnType.CURSOR;
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final int getVarcharSize(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("cursor ").child(factory);
    }
}
