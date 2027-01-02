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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;

public interface FilteredGroupByFunction extends GroupByFunction, BinaryFunction {
    static GroupByFunction of(GroupByFunction aggregate, Function predicate) {
        return aggregate instanceof SymbolFunction symbol
                ? new SymbolResult(aggregate, predicate, symbol)
                : new ValueResult(aggregate, predicate);
    }

    @Override
    GroupByFunction getLeft();

    @Override
    default void computeFirst(MapValue value, Record record, long rowId) {
        boolean include = getRight().getBool(record);
        if (include) {
            getLeft().computeFirst(value, record, rowId);
            value.putBool(getValueIndex() - 1, true);
        } else {
            setEmpty(value);
        }
    }

    @Override
    default void computeNext(MapValue value, Record record, long rowId) {
        if (getRight().getBool(record)) {
            if (value.getBool(getValueIndex() - 1)) {
                getLeft().computeNext(value, record, rowId);
            } else {
                getLeft().computeFirst(value, record, rowId);
                value.putBool(getValueIndex() - 1, true);
            }
        }
    }

    @Override
    default void initSharedFrom(GroupByFunction primary) {
        getLeft().initSharedFrom(((FilteredGroupByFunction) primary).getLeft());
    }

    @Override
    default void initValueTypes(ArrayColumnTypes types) {
        types.add(ColumnType.BOOLEAN);
        getLeft().initValueTypes(types);
    }

    @Override
    default void interpolateBoundary(MapValue first, MapValue second, long boundary, boolean end) {
        getLeft().interpolateBoundary(first, second, boundary, end);
    }

    @Override
    default void interpolateGap(MapValue value, MapValue first, MapValue second, long timestamp) {
        getLeft().interpolateGap(value, first, second, timestamp);
    }

    @Override
    default boolean isConstant() {
        return false;
    }

    @Override
    default void merge(MapValue dest, MapValue src) {
        if (src.getBool(getValueIndex() - 1)) {
            getLeft().merge(dest, src);
            dest.putBool(getValueIndex() - 1, true);
        }
    }

    @Override
    default void setEmpty(MapValue value) {
        getLeft().setEmpty(value);
        value.putBool(getValueIndex() - 1, false);
    }

    @Override
    default boolean supportsParallelism() {
        return getLeft().supportsParallelism() && getRight().supportsParallelism();
    }

    @Override
    default void toPlan(PlanSink sink) {
        sink.val(getLeft()).val(" filter (where ").val(getRight()).val(')');
    }

    @Override
    default void clear() {
        getLeft().clear();
    }

    @Override
    default int getValueIndex() {
        return getLeft().getValueIndex();
    }

    @Override
    default long getCardinalityStat() {
        return getLeft().getCardinalityStat();
    }

    @Override
    default int getSampleByFlags() {
        return getLeft().getSampleByFlags();
    }

    @Override
    default boolean hasNonNullEmptyValue() {
        return getLeft().hasNonNullEmptyValue();
    }

    @Override
    default void initValueIndex(int valueIndex) {
        getLeft().initValueIndex(valueIndex);
    }

    @Override
    default boolean isAscendingTimestampRequired() {
        return getLeft().isAscendingTimestampRequired();
    }

    @Override
    default boolean isInterpolationSupported() {
        return getLeft().isInterpolationSupported();
    }

    @Override
    default boolean isScalar() {
        return getLeft().isScalar();
    }

    @Override
    default void recomputeFirst(MapValue value, Record record, long rowId) {
        if (getRight().getBool(record)) {
            getLeft().recomputeFirst(value, record, rowId);
            value.putBool(getValueIndex() - 1, true);
        } else {
            setEmpty(value);
        }
    }

    @Override
    default boolean isTimestampArgumentRequired() {
        return getLeft().isTimestampArgumentRequired();
    }

    @Override
    default void resetStats() {
        getLeft().resetStats();
    }

    @Override
    default void reusePoolFrom(int slot) {
        getLeft().reusePoolFrom(slot);
    }

    @Override
    default void setAllocator(GroupByAllocator allocator) {
        getLeft().setAllocator(allocator);
    }

    @Override
    default void setNull(MapValue value) {
        getLeft().setNull(value);
    }

    @Override
    default void setByte(MapValue value, byte result) {
        getLeft().setByte(value, result);
    }

    @Override
    default void setShort(MapValue value, short result) {
        getLeft().setShort(value, result);
    }

    @Override
    default void setInt(MapValue value, int result) {
        getLeft().setInt(value, result);
    }

    @Override
    default void setLong(MapValue value, long result) {
        getLeft().setLong(value, result);
    }

    @Override
    default void setFloat(MapValue value, float result) {
        getLeft().setFloat(value, result);
    }

    @Override
    default void setDouble(MapValue value, double result) {
        getLeft().setDouble(value, result);
    }

    @Override
    default void setDecimal128(MapValue value, Decimal128 result) {
        getLeft().setDecimal128(value, result);
    }

    @Override
    default void setDecimal256(MapValue value, Decimal256 result) {
        getLeft().setDecimal256(value, result);
    }

    final class SymbolResult extends SymbolFunction implements FilteredGroupByFunction {
        private final GroupByFunction aggregate;
        private final Function predicate;
        private final SymbolFunction symbol;

        SymbolResult(GroupByFunction aggregate, Function predicate, SymbolFunction symbol) {
            this.aggregate = aggregate;
            this.predicate = predicate;
            this.symbol = symbol;
        }

        @Override
        public GroupByFunction getLeft() {
            return aggregate;
        }

        @Override
        public Function getRight() {
            return predicate;
        }

        @Override
        public boolean supportsParallelism() {
            return FilteredGroupByFunction.super.supportsParallelism();
        }

        @Override
        public int getInt(Record rec) {
            return symbol.getInt(rec);
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return symbol.getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return symbol.getSymbolB(rec);
        }

        @Override
        public SymbolTable newSymbolTable() {
            return symbol.newSymbolTable();
        }

        @Override
        public boolean isSymbolTableStatic() {
            return symbol.isSymbolTableStatic();
        }

        @Override
        public StaticSymbolTable getStaticSymbolTable() {
            return symbol.getStaticSymbolTable();
        }

        @Override
        public boolean supportsKeyValueAccess() {
            return symbol.supportsKeyValueAccess();
        }

        @Override
        public CharSequence valueOf(int key) {
            return symbol.valueOf(key);
        }

        @Override
        public CharSequence valueBOf(int key) {
            return symbol.valueBOf(key);
        }

    }

    record ValueResult(GroupByFunction getLeft, Function getRight) implements FilteredGroupByFunction {

        @Override
        public ArrayView getArray(Record rec) {
            return getLeft().getArray(rec);
        }

        @Override
        public BinarySequence getBin(Record rec) {
            return getLeft().getBin(rec);
        }

        @Override
        public long getBinLen(Record rec) {
            return getLeft().getBinLen(rec);
        }

        @Override
        public boolean getBool(Record rec) {
            return getLeft().getBool(rec);
        }

        @Override
        public byte getByte(Record rec) {
            return getLeft().getByte(rec);
        }

        @Override
        public char getChar(Record rec) {
            return getLeft().getChar(rec);
        }

        @Override
        public long getDate(Record rec) {
            return getLeft().getDate(rec);
        }

        @Override
        public void getDecimal128(Record rec, Decimal128 sink) {
            getLeft().getDecimal128(rec, sink);
        }

        @Override
        public short getDecimal16(Record rec) {
            return getLeft().getDecimal16(rec);
        }

        @Override
        public void getDecimal256(Record rec, Decimal256 sink) {
            getLeft().getDecimal256(rec, sink);
        }

        @Override
        public int getDecimal32(Record rec) {
            return getLeft().getDecimal32(rec);
        }

        @Override
        public long getDecimal64(Record rec) {
            return getLeft().getDecimal64(rec);
        }

        @Override
        public byte getDecimal8(Record rec) {
            return getLeft().getDecimal8(rec);
        }

        @Override
        public double getDouble(Record rec) {
            return getLeft().getDouble(rec);
        }

        @Override
        public float getFloat(Record rec) {
            return getLeft().getFloat(rec);
        }

        @Override
        public byte getGeoByte(Record rec) {
            return getLeft().getGeoByte(rec);
        }

        @Override
        public int getGeoInt(Record rec) {
            return getLeft().getGeoInt(rec);
        }

        @Override
        public long getGeoLong(Record rec) {
            return getLeft().getGeoLong(rec);
        }

        @Override
        public short getGeoShort(Record rec) {
            return getLeft().getGeoShort(rec);
        }

        @Override
        public int getIPv4(Record rec) {
            return getLeft().getIPv4(rec);
        }

        @Override
        public int getInt(Record rec) {
            return getLeft().getInt(rec);
        }

        @Override
        public Interval getInterval(Record rec) {
            return getLeft().getInterval(rec);
        }

        @Override
        public long getLong(Record rec) {
            return getLeft().getLong(rec);
        }

        @Override
        public long getLong128Hi(Record rec) {
            return getLeft().getLong128Hi(rec);
        }

        @Override
        public long getLong128Lo(Record rec) {
            return getLeft().getLong128Lo(rec);
        }

        @Override
        public void getLong256(Record rec, CharSink<?> sink) {
            getLeft().getLong256(rec, sink);
        }

        @Override
        public Long256 getLong256A(Record rec) {
            return getLeft().getLong256A(rec);
        }

        @Override
        public Long256 getLong256B(Record rec) {
            return getLeft().getLong256B(rec);
        }

        @Override
        public RecordCursorFactory getRecordCursorFactory() {
            return getLeft().getRecordCursorFactory();
        }

        @Override
        public short getShort(Record rec) {
            return getLeft().getShort(rec);
        }

        @Override
        public CharSequence getStrA(Record rec) {
            return getLeft().getStrA(rec);
        }

        @Override
        public CharSequence getStrB(Record rec) {
            return getLeft().getStrB(rec);
        }

        @Override
        public int getStrLen(Record rec) {
            return getLeft().getStrLen(rec);
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return getLeft().getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return getLeft().getSymbolB(rec);
        }

        @Override
        public long getTimestamp(Record rec) {
            return getLeft().getTimestamp(rec);
        }

        @Override
        public int getType() {
            return getLeft().getType();
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return getLeft().getVarcharA(rec);
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return getLeft().getVarcharB(rec);
        }

        @Override
        public int getVarcharSize(Record rec) {
            return getLeft().getVarcharSize(rec);
        }
    }
}
