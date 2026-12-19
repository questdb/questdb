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

import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;

public abstract class SelectedFunction implements Function {
    protected abstract Function select(Record record);

    protected Record source(Record record) {
        return record;
    }

    @Override
    public ArrayView getArray(Record rec) {
        return select(rec).getArray(source(rec));
    }

    @Override
    public BinarySequence getBin(Record rec) {
        return select(rec).getBin(source(rec));
    }

    @Override
    public long getBinLen(Record rec) {
        return select(rec).getBinLen(source(rec));
    }

    @Override
    public boolean getBool(Record rec) {
        return select(rec).getBool(source(rec));
    }

    @Override
    public byte getByte(Record rec) {
        return select(rec).getByte(source(rec));
    }

    @Override
    public char getChar(Record rec) {
        return select(rec).getChar(source(rec));
    }

    @Override
    public long getDate(Record rec) {
        return select(rec).getDate(source(rec));
    }

    @Override
    public void getDecimal128(Record rec, Decimal128 sink) {
        select(rec).getDecimal128(source(rec), sink);
    }

    @Override
    public short getDecimal16(Record rec) {
        return select(rec).getDecimal16(source(rec));
    }

    @Override
    public void getDecimal256(Record rec, Decimal256 sink) {
        select(rec).getDecimal256(source(rec), sink);
    }

    @Override
    public int getDecimal32(Record rec) {
        return select(rec).getDecimal32(source(rec));
    }

    @Override
    public long getDecimal64(Record rec) {
        return select(rec).getDecimal64(source(rec));
    }

    @Override
    public byte getDecimal8(Record rec) {
        return select(rec).getDecimal8(source(rec));
    }

    @Override
    public double getDouble(Record rec) {
        return select(rec).getDouble(source(rec));
    }

    @Override
    public float getFloat(Record rec) {
        return select(rec).getFloat(source(rec));
    }

    @Override
    public byte getGeoByte(Record rec) {
        return select(rec).getGeoByte(source(rec));
    }

    @Override
    public int getGeoInt(Record rec) {
        return select(rec).getGeoInt(source(rec));
    }

    @Override
    public long getGeoLong(Record rec) {
        return select(rec).getGeoLong(source(rec));
    }

    @Override
    public short getGeoShort(Record rec) {
        return select(rec).getGeoShort(source(rec));
    }

    @Override
    public int getIPv4(Record rec) {
        return select(rec).getIPv4(source(rec));
    }

    @Override
    public int getInt(Record rec) {
        return select(rec).getInt(source(rec));
    }

    @Override
    public Interval getInterval(Record rec) {
        return select(rec).getInterval(source(rec));
    }

    @Override
    public long getLong(Record rec) {
        return select(rec).getLong(source(rec));
    }

    @Override
    public long getLong128Hi(Record rec) {
        return select(rec).getLong128Hi(source(rec));
    }

    @Override
    public long getLong128Lo(Record rec) {
        return select(rec).getLong128Lo(source(rec));
    }

    @Override
    public void getLong256(Record rec, CharSink<?> sink) {
        select(rec).getLong256(source(rec), sink);
    }

    @Override
    public Long256 getLong256A(Record rec) {
        return select(rec).getLong256A(source(rec));
    }

    @Override
    public Long256 getLong256B(Record rec) {
        return select(rec).getLong256B(source(rec));
    }

    @Override
    public short getShort(Record rec) {
        return select(rec).getShort(source(rec));
    }

    @Override
    public CharSequence getStrA(Record rec) {
        return select(rec).getStrA(source(rec));
    }

    @Override
    public CharSequence getStrB(Record rec) {
        return select(rec).getStrB(source(rec));
    }

    @Override
    public int getStrLen(Record rec) {
        return select(rec).getStrLen(source(rec));
    }

    @Override
    public CharSequence getSymbol(Record rec) {
        return select(rec).getSymbol(source(rec));
    }

    @Override
    public CharSequence getSymbolB(Record rec) {
        return select(rec).getSymbolB(source(rec));
    }

    @Override
    public long getTimestamp(Record rec) {
        return select(rec).getTimestamp(source(rec));
    }

    @Override
    public Utf8Sequence getVarcharA(Record rec) {
        return select(rec).getVarcharA(source(rec));
    }

    @Override
    public Utf8Sequence getVarcharB(Record rec) {
        return select(rec).getVarcharB(source(rec));
    }

    @Override
    public int getVarcharSize(Record rec) {
        return select(rec).getVarcharSize(source(rec));
    }
}
