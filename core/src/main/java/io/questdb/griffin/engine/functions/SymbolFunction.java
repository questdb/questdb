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
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Symbol API allows record cursor consumers to store "int" value of symbol function
 * and then retrieve CharSequence values via SymbolTable. Symbol Table is typically
 * populated by function dynamically, in that values that have not yet been returned via
 * getInt() are not cached.
 * <p>
 * A function that opts into {@link #supportsKeyValueAccess()} must return
 * {@link SymbolTable#VALUE_IS_NULL} from {@link #getInt(Record)} for a null symbol and a
 * non-negative key for every non-null symbol. See {@link SymbolTable#supportsKeyValueAccess()}.
 */
public abstract class SymbolFunction implements Function, SymbolTable {
    private final Utf8StringSink utf8SinkA = new Utf8StringSink();
    private final Utf8StringSink utf8SinkB = new Utf8StringSink();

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

    /**
     * The first character of the symbol; 0 for NULL and for an empty symbol, as for empty text, see
     * {@link io.questdb.griffin.SqlUtil#implicitCastStrAsChar}.
     */
    @Override
    public char getChar(Record rec) {
        return SqlUtil.implicitCastSymbolAsChar(getSymbol(rec));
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
        return SqlUtil.implicitCastStrAsDouble(getStrA(rec));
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
        return SqlUtil.implicitCastStrAsIPv4(getSymbol(rec));
    }

    @Override
    public @NotNull Interval getInterval(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final long getLong(Record rec) {
        return SqlUtil.implicitCastStrAsLong(getStrA(rec));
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

    @Override
    public RecordCursorFactory getRecordCursorFactory() {
        throw new UnsupportedOperationException();
    }

    @Override
    public final short getShort(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public @Nullable StaticSymbolTable getStaticSymbolTable() {
        return null;
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return getSymbol(rec);
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return getSymbolB(rec);
    }

    @Override
    public int getStrLen(Record rec) {
        return TableUtils.lengthOf(getSymbol(rec));
    }

    @Override
    public final long getTimestamp(Record rec) {
        return NanosTimestampDriver.INSTANCE.implicitCast(getSymbol(rec), ColumnType.SYMBOL);
    }

    @Override
    public final int getType() {
        return ColumnType.SYMBOL;
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        final CharSequence cs = getStrA(rec);
        if (cs != null) {
            utf8SinkA.clear();
            utf8SinkA.put(cs);
            return utf8SinkA;
        }
        return null;
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        final CharSequence cs = getStrB(rec);
        if (cs != null) {
            utf8SinkB.clear();
            utf8SinkB.put(cs);
            return utf8SinkB;
        }
        return null;
    }

    @Override
    public final int getVarcharSize(Record rec) {
        final CharSequence cs = getSymbol(rec);
        return cs != null ? Utf8s.utf8Bytes(cs) : TableUtils.NULL_LEN;
    }

    /**
     * Returns true if the symbol table is static (immutable).
     *
     * @return true if the symbol table is static
     */
    public abstract boolean isSymbolTableStatic();

    // The type conversion getters of this class write to per-instance sinks, so several
    // threads cannot share one instance. A subclass may report true only when it replaces
    // those getters with stateless ones and its arguments are thread-safe. For an aggregate
    // function the flag means that workers can aggregate through one instance; see
    // Function.isThreadSafe().
    @Override
    public boolean isThreadSafe() {
        return false;
    }

    /**
     * A symbol table to enable concurrent SQL execution. During such execution the returned
     * tables are assigned to individual executing threads.
     * <p>
     * A function that reports {@link #supportsParallelism()} {@code == true} must return an
     * independent snapshot here, safe to read from another thread while this function keeps
     * advancing. A function that reports {@code supportsParallelism() == false} is cloned per
     * worker for a parallel filter (it is also thread-unsafe), so each instance stays
     * single-threaded and MAY instead return a live view over its own state.
     * Such a view is valid only for serial reads, but like any other implementation it must return
     * values that stay readable for the life of the table: a caller may hold a value across further
     * reads of the source function.
     * {@link io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory.Func} returns
     * such a live view, backed by append-only storage so its values survive later interning. That
     * storage never moves, so another thread may read through the view the keys handed over to it.
     *
     * @return symbol table for concurrent execution (an independent snapshot when parallel, otherwise
     * possibly a live serial view)
     */
    public SymbolTable newSymbolTable() {
        return null;
    }

    @Override
    public boolean supportsParallelism() {
        return false;
    }
}
