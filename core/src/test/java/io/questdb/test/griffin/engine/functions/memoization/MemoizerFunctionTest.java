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


package io.questdb.test.griffin.engine.functions.memoization;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.SingleElementDoubleArray;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.DoubleFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.columns.BooleanColumn;
import io.questdb.griffin.engine.functions.columns.ByteColumn;
import io.questdb.griffin.engine.functions.columns.CharColumn;
import io.questdb.griffin.engine.functions.columns.DateColumn;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.columns.DoubleColumn;
import io.questdb.griffin.engine.functions.columns.FloatColumn;
import io.questdb.griffin.engine.functions.columns.IPv4Column;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.Long256Column;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.ShortColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.columns.UuidColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.memoization.ArrayFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.BooleanFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.ByteFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.CharFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DateFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DecimalFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.DoubleFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.FloatFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.IPv4FunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.IntFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.Long256FunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.LongFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.functions.memoization.ShortFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.StrFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.SymbolFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.TimestampFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.UuidFunctionMemoizer;
import io.questdb.griffin.engine.functions.memoization.VarcharFunctionMemoizer;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import org.junit.Assert;
import org.junit.Test;

/**
 * The invalidation half of the memoizer contract: a memoizer caches a value, not a position, so
 * every event that moves the cursor without producing a row has to drop the cache. A cursor that
 * skips one serves the previous row's value with no fault to show for it - the shape of the live
 * view O3 replay bug that {@code ProjectingRecordCursor} shipped with.
 * <p>
 * DoubleFunctionMemoizer stands in for all eighteen there: they differ only in the getter that
 * fills the cache, and every one of them clears through the same interface defaults.
 * <p>
 * The other half is the record: a cursor's record A and record B share one memoizer and may sit on
 * different rows, so every getter of every memoizer has to recompute for a record other than the
 * one it cached. {@link #testEveryGetterRecomputesForAnotherRecord()} covers each getter.
 */
public class MemoizerFunctionTest {

    @Test
    public void testClearMemoRecomputesOnTheNextGetter() {
        final CountingDoubleFunction arg = new CountingDoubleFunction(1.5);
        final DoubleFunctionMemoizer memoizer = new DoubleFunctionMemoizer(arg);

        Assert.assertEquals(1.5, memoizer.getDouble(null), 0.0);
        Assert.assertEquals(1, arg.callCount);
        // Second read of the same row answers from the cache.
        Assert.assertEquals(1.5, memoizer.getDouble(null), 0.0);
        Assert.assertEquals(1, arg.callCount);

        arg.value = 2.5;
        memoizer.clearMemo();
        Assert.assertEquals(2.5, memoizer.getDouble(null), 0.0);
        Assert.assertEquals(2, arg.callCount);
    }

    @Test
    public void testEveryGetterRecomputesForAnotherRecord() {
        final int arrayType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        final int decimalType = ColumnType.DECIMAL_DEFAULT_TYPE;
        final Decimal128 decimal128 = new Decimal128();
        final Decimal256 decimal256 = new Decimal256();
        final StringSink sink = new StringSink();
        // one case per getter that takes a record
        final Getter[] getters = {
                new Getter("getArray", new ArrayFunctionMemoizer(ArrayColumn.newInstance(0, arrayType)), (fn, rec) -> {
                    final ArrayView array = fn.getArray(rec);
                    return array.getDimCount() + ":" + array.getDouble(0);
                }),
                new Getter("getBool", new BooleanFunctionMemoizer(BooleanColumn.newInstance(0)), Function::getBool),
                new Getter("getByte", new ByteFunctionMemoizer(ByteColumn.newInstance(0)), Function::getByte),
                new Getter("getChar", new CharFunctionMemoizer(new CharColumn(0)), Function::getChar),
                new Getter("getDate", new DateFunctionMemoizer(DateColumn.newInstance(0)), Function::getDate),
                new Getter("getDecimal128", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), (fn, rec) -> {
                    fn.getDecimal128(rec, decimal128);
                    return decimal128.getHigh() + ":" + decimal128.getLow();
                }),
                new Getter("getDecimal16", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), Function::getDecimal16),
                new Getter("getDecimal256", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), (fn, rec) -> {
                    fn.getDecimal256(rec, decimal256);
                    return decimal256.getHh() + ":" + decimal256.getHl() + ":" + decimal256.getLh() + ":" + decimal256.getLl();
                }),
                new Getter("getDecimal32", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), Function::getDecimal32),
                new Getter("getDecimal64", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), Function::getDecimal64),
                new Getter("getDecimal8", new DecimalFunctionMemoizer(DecimalColumn.newInstance(0, decimalType)), Function::getDecimal8),
                new Getter("getDouble", new DoubleFunctionMemoizer(DoubleColumn.newInstance(0)), Function::getDouble),
                new Getter("getFloat", new FloatFunctionMemoizer(FloatColumn.newInstance(0)), Function::getFloat),
                new Getter("getIPv4", new IPv4FunctionMemoizer(IPv4Column.newInstance(0)), Function::getIPv4),
                new Getter("getInt", new IntFunctionMemoizer(IntColumn.newInstance(0)), Function::getInt),
                new Getter("getLong", new LongFunctionMemoizer(LongColumn.newInstance(0)), Function::getLong),
                new Getter("getLong128Hi", new UuidFunctionMemoizer(UuidColumn.newInstance(0)), Function::getLong128Hi),
                new Getter("getLong128Lo", new UuidFunctionMemoizer(UuidColumn.newInstance(0)), Function::getLong128Lo),
                new Getter("getLong256", new Long256FunctionMemoizer(Long256Column.newInstance(0)), (fn, rec) -> {
                    sink.clear();
                    fn.getLong256(rec, sink);
                    return sink.toString();
                }),
                new Getter("getLong256A", new Long256FunctionMemoizer(Long256Column.newInstance(0)), (fn, rec) -> fn.getLong256A(rec).getLong0()),
                new Getter("getLong256B", new Long256FunctionMemoizer(Long256Column.newInstance(0)), (fn, rec) -> fn.getLong256B(rec).getLong0()),
                new Getter("getShort", new ShortFunctionMemoizer(ShortColumn.newInstance(0)), Function::getShort),
                new Getter("getStrA", new StrFunctionMemoizer(new StrColumn(0)), (fn, rec) -> fn.getStrA(rec).toString()),
                new Getter("getStrB", new StrFunctionMemoizer(new StrColumn(0)), (fn, rec) -> fn.getStrB(rec).toString()),
                new Getter("getSymbol", new SymbolFunctionMemoizer(new RowSymbolFunction()), (fn, rec) -> fn.getSymbol(rec).toString()),
                new Getter("getSymbolB", new SymbolFunctionMemoizer(new RowSymbolFunction()), (fn, rec) -> fn.getSymbolB(rec).toString()),
                new Getter("getSymbol's key", new SymbolFunctionMemoizer(new RowSymbolFunction()), Function::getInt),
                new Getter("getTimestamp", new TimestampFunctionMemoizer(TimestampColumn.newInstance(0, ColumnType.TIMESTAMP)), Function::getTimestamp),
                new Getter("getVarcharA", new VarcharFunctionMemoizer(new VarcharColumn(0)), (fn, rec) -> fn.getVarcharA(rec).toString()),
                new Getter("getVarcharB", new VarcharFunctionMemoizer(new VarcharColumn(0)), (fn, rec) -> fn.getVarcharB(rec).toString()),
        };

        final RowRecord recA = new RowRecord(1);
        final RowRecord recB = new RowRecord(2);
        for (Getter getter : getters) {
            final MemoizerFunction memoizer = getter.memoizer;
            try {
                // the wrapped function, read directly, says what each record holds
                final String expectedA = String.valueOf(getter.reader.read(memoizer.getArg(), recA));
                final String expectedB = String.valueOf(getter.reader.read(memoizer.getArg(), recB));
                Assert.assertNotEquals(getter.name, expectedA, expectedB);

                Assert.assertEquals(getter.name, expectedA, String.valueOf(getter.reader.read(memoizer, recA)));
                // a second read of the same record answers from the cache
                final int readCount = recA.readCount;
                Assert.assertEquals(getter.name, expectedA, String.valueOf(getter.reader.read(memoizer, recA)));
                Assert.assertEquals(getter.name, readCount, recA.readCount);

                // record B sits on another row and no clearMemo() separates the reads
                Assert.assertEquals(getter.name, expectedB, String.valueOf(getter.reader.read(memoizer, recB)));
                Assert.assertEquals(getter.name, expectedA, String.valueOf(getter.reader.read(memoizer, recA)));
                Assert.assertEquals(getter.name, expectedB, String.valueOf(getter.reader.read(memoizer, recB)));

                // the same record on another row: the owner's clearMemo() makes the getter recompute
                recA.row = 4;
                memoizer.clearMemo();
                final String expectedMoved = String.valueOf(getter.reader.read(memoizer.getArg(), recA));
                Assert.assertNotEquals(getter.name, expectedA, expectedMoved);
                Assert.assertEquals(getter.name, expectedMoved, String.valueOf(getter.reader.read(memoizer, recA)));
                recA.row = 1;
            } finally {
                Misc.free(memoizer);
            }
        }
    }

    @Test
    public void testInitClearsTheCachedValue() throws SqlException {
        final CountingDoubleFunction arg = new CountingDoubleFunction(1.5);
        final DoubleFunctionMemoizer memoizer = new DoubleFunctionMemoizer(arg);

        Assert.assertEquals(1.5, memoizer.getDouble(null), 0.0);

        // A rebind onto another cursor. Without the clear the first read on the new base
        // answers with the last row of the previous one.
        arg.value = 2.5;
        memoizer.init(null, null);
        Assert.assertEquals(2.5, memoizer.getDouble(null), 0.0);
        Assert.assertEquals(2, arg.callCount);
        Assert.assertEquals(1, arg.initCount);
    }

    @Test
    public void testToTopClearsTheCachedValue() {
        final CountingDoubleFunction arg = new CountingDoubleFunction(1.5);
        final DoubleFunctionMemoizer memoizer = new DoubleFunctionMemoizer(arg);

        Assert.assertEquals(1.5, memoizer.getDouble(null), 0.0);

        // A rewind. Without the clear the first row of the new traversal answers with the
        // last row of the previous one.
        arg.value = 2.5;
        memoizer.toTop();
        Assert.assertEquals(2.5, memoizer.getDouble(null), 0.0);
        Assert.assertEquals(2, arg.callCount);
        // The clear must not cost the delegation: the wrapped function rewinds too.
        Assert.assertEquals(1, arg.toTopCount);
    }

    private static class CountingDoubleFunction extends DoubleFunction {
        int callCount;
        int initCount;
        int toTopCount;
        double value;

        private CountingDoubleFunction(double value) {
            this.value = value;
        }

        @Override
        public double getDouble(Record rec) {
            callCount++;
            return value;
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
            initCount++;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public void toTop() {
            toTopCount++;
        }
    }

    private record Getter(String name, MemoizerFunction memoizer, Reader reader) {
    }

    @FunctionalInterface
    private interface Reader {
        Object read(Function fn, Record rec);
    }

    // A record whose every column derives its value from the row the record sits on.
    private static class RowRecord implements Record {
        private final SingleElementDoubleArray array = new SingleElementDoubleArray(1);
        private final Long256Impl long256A = new Long256Impl();
        private final Long256Impl long256B = new Long256Impl();
        int readCount;
        long row;

        private RowRecord(long row) {
            this.row = row;
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            readCount++;
            array.of(row);
            return array;
        }

        @Override
        public boolean getBool(int col) {
            readCount++;
            return (row & 1) == 1;
        }

        @Override
        public byte getByte(int col) {
            readCount++;
            return (byte) row;
        }

        @Override
        public char getChar(int col) {
            readCount++;
            return (char) ('a' + row);
        }

        @Override
        public long getDate(int col) {
            readCount++;
            return row;
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            readCount++;
            sink.ofRaw(0, row);
        }

        @Override
        public short getDecimal16(int col) {
            readCount++;
            return (short) row;
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            readCount++;
            sink.ofRaw(0, 0, 0, row);
        }

        @Override
        public int getDecimal32(int col) {
            readCount++;
            return (int) row;
        }

        @Override
        public long getDecimal64(int col) {
            readCount++;
            return row;
        }

        @Override
        public byte getDecimal8(int col) {
            readCount++;
            return (byte) row;
        }

        @Override
        public double getDouble(int col) {
            readCount++;
            return row + 0.5;
        }

        @Override
        public float getFloat(int col) {
            readCount++;
            return row + 0.25f;
        }

        @Override
        public int getIPv4(int col) {
            readCount++;
            return (int) row;
        }

        @Override
        public int getInt(int col) {
            readCount++;
            return (int) row;
        }

        @Override
        public long getLong(int col) {
            readCount++;
            return row;
        }

        @Override
        public long getLong128Hi(int col) {
            readCount++;
            return row + 100;
        }

        @Override
        public long getLong128Lo(int col) {
            readCount++;
            return row;
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            readCount++;
            Numbers.appendLong256(row, 0, 0, 0, sink);
        }

        @Override
        public Long256 getLong256A(int col) {
            readCount++;
            long256A.setAll(row, 0, 0, 0);
            return long256A;
        }

        @Override
        public Long256 getLong256B(int col) {
            readCount++;
            long256B.setAll(row, 0, 0, 0);
            return long256B;
        }

        @Override
        public short getShort(int col) {
            readCount++;
            return (short) row;
        }

        @Override
        public CharSequence getStrA(int col) {
            readCount++;
            return "str" + row;
        }

        @Override
        public CharSequence getStrB(int col) {
            readCount++;
            return "str" + row;
        }

        @Override
        public long getTimestamp(int col) {
            readCount++;
            return row;
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            readCount++;
            return new Utf8String("varchar" + row);
        }

        @Override
        public Utf8Sequence getVarcharB(int col) {
            readCount++;
            return new Utf8String("varchar" + row);
        }
    }

    // A symbol function that reads its key from the record and resolves it itself, like a symbol column.
    private static class RowSymbolFunction extends SymbolFunction {

        @Override
        public int getInt(Record rec) {
            return rec.getInt(0);
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return valueOf(getInt(rec));
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return valueBOf(getInt(rec));
        }

        @Override
        public boolean isSymbolTableStatic() {
            return false;
        }

        @Override
        public boolean isThreadSafe() {
            return false;
        }

        @Override
        public CharSequence valueBOf(int key) {
            return "symbol" + key;
        }

        @Override
        public CharSequence valueOf(int key) {
            return "symbol" + key;
        }
    }
}
