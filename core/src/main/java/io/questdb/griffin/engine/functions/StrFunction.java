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
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlUtil;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.NotNull;

public abstract class StrFunction implements Function {
    private Utf8StringSink utf8SinkA;
    private Utf8StringSink utf8SinkB;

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
        return SqlUtil.implicitCastStrAsByte(getStrA(rec));
    }

    @Override
    public final char getChar(Record rec) {
        return SqlUtil.implicitCastStrAsChar(getStrA(rec));
    }

    @Override
    public final long getDate(Record rec) {
        return MillisTimestampDriver.INSTANCE.implicitCast(getStrA(rec));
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
        return SqlUtil.implicitCastStrAsFloat(getStrA(rec));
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
        return SqlUtil.implicitCastStrAsIPv4(getStrA(rec));
    }

    @Override
    public final int getInt(Record rec) {
        return SqlUtil.implicitCastStrAsInt(getStrA(rec));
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
    public final void getLong256(Record rec, CharSink<?> sink) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final Long256 getLong256A(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final Long256 getLong256B(Record rec) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final RecordCursorFactory getRecordCursorFactory() {
        throw new UnsupportedOperationException();
    }

    @Override
    public final short getShort(Record rec) {
        return SqlUtil.implicitCastStrAsShort(getStrA(rec));
    }

    @Override
    public int getStrLen(Record rec) {
        return TableUtils.lengthOf(getStrA(rec));
    }

    @Override
    public final CharSequence getSymbol(Record rec) {
        return getStrA(rec);
    }

    @Override
    public final CharSequence getSymbolB(Record rec) {
        return getStrB(rec);
    }

    @Override
    public final long getTimestamp(Record rec) {
        return NanosTimestampDriver.INSTANCE.implicitCast(getStrA(rec));
    }

    @Override
    public final int getType() {
        return ColumnType.STRING;
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        final CharSequence cs = getStrA(rec);
        return cs != null ? utf8A(cs) : null;
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        final CharSequence cs = getStrB(rec);
        if (cs == null) {
            return null;
        }
        if (utf8SinkB == null) {
            utf8SinkB = new Utf8StringSink();
        }
        utf8SinkB.clear();
        utf8SinkB.put(cs);
        return utf8SinkB;
    }

    @Override
    public int getVarcharSize(Record rec) {
        final CharSequence utf16Value = getStrA(rec);
        return utf16Value != null ? utf8A(utf16Value).size() : TableUtils.NULL_LEN;
    }

    /**
     * The UTF-8 encoding of {@code cs} in a sink the function allocates on first use, so a function that never
     * reads its value as VARCHAR, such as a constant, allocates none.
     */
    private Utf8StringSink utf8A(CharSequence cs) {
        if (utf8SinkA == null) {
            utf8SinkA = new Utf8StringSink();
        }
        utf8SinkA.clear();
        utf8SinkA.put(cs);
        return utf8SinkA;
    }

    // The type conversion getters of this class write to per-instance sinks, so several
    // threads cannot share one instance. A subclass may report true only when it replaces
    // those getters with stateless ones and its arguments are thread-safe. For an aggregate
    // function the flag means that workers can aggregate through one instance; see
    // Function.isThreadSafe().
    @Override
    public boolean isThreadSafe() {
        return false;
    }
}
