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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.cast.CastToSymbolDictionary;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * {@link FullOuterJoinRecord} variant that evaluates coalesced outer-ref tag columns
 * ({@code col >= tagBase}) directly from {@code hasMaster() ? master : slave} with zero
 * wrapper factories and iterative non-recursive chaining across multiple FULL JOINs.
 */
public final class CoalescedTagFullOuterJoinRecord extends FullOuterJoinRecord implements CoalescedTagRecord {
    private final @Nullable ObjList<CastToSymbolDictionary> dynamicSymbolDicts;
    private final int tagBase;
    private final CoalescedTagSpec tagSpec;

    public CoalescedTagFullOuterJoinRecord(
            int split,
            Record masterNullRecord,
            Record slaveNullRecord,
            CoalescedTagSpec tagSpec,
            @Nullable ObjList<CastToSymbolDictionary> dynamicSymbolDicts
    ) {
        super(split, masterNullRecord, slaveNullRecord);
        this.tagSpec = tagSpec;
        this.tagBase = tagSpec.getTagBase();
        this.dynamicSymbolDicts = dynamicSymbolDicts;
    }

    @Override
    public ArrayView getArray(int col, int columnType) {
        if (col < tagBase) {
            return super.getArray(col, columnType);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getArray(c, columnType);
    }

    @Override
    public int getArrayDimLen(int col, int columnType, int dim) {
        if (col < tagBase) {
            return super.getArrayDimLen(col, columnType, dim);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getArrayDimLen(c, columnType, dim);
    }

    @Override
    public double getArrayDouble1d2d(int col, int columnType, int idx0, int idx1) {
        if (col < tagBase) {
            return super.getArrayDouble1d2d(col, columnType, idx0, idx1);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getArrayDouble1d2d(c, columnType, idx0, idx1);
    }

    @Override
    public BinarySequence getBin(int col) {
        if (col < tagBase) {
            return super.getBin(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getBin(c);
    }

    @Override
    public long getBinLen(int col) {
        if (col < tagBase) {
            return super.getBinLen(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getBinLen(c);
    }

    @Override
    public boolean getBool(int col) {
        if (col < tagBase) {
            return super.getBool(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getBool(c);
    }

    @Override
    public byte getByte(int col) {
        if (col < tagBase) {
            return super.getByte(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getByte(c);
    }

    @Override
    public char getChar(int col) {
        if (col < tagBase) {
            return super.getChar(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getChar(c);
    }

    @Override
    public long getDate(int col) {
        if (col < tagBase) {
            return super.getDate(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDate(c);
    }

    @Override
    public void getDecimal128(int col, Decimal128 sink) {
        if (col < tagBase) {
            super.getDecimal128(col, sink);
            return;
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        r.getDecimal128(c, sink);
    }

    @Override
    public short getDecimal16(int col) {
        if (col < tagBase) {
            return super.getDecimal16(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDecimal16(c);
    }

    @Override
    public void getDecimal256(int col, Decimal256 sink) {
        if (col < tagBase) {
            super.getDecimal256(col, sink);
            return;
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        r.getDecimal256(c, sink);
    }

    @Override
    public int getDecimal32(int col) {
        if (col < tagBase) {
            return super.getDecimal32(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDecimal32(c);
    }

    @Override
    public long getDecimal64(int col) {
        if (col < tagBase) {
            return super.getDecimal64(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDecimal64(c);
    }

    @Override
    public byte getDecimal8(int col) {
        if (col < tagBase) {
            return super.getDecimal8(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDecimal8(c);
    }

    @Override
    public double getDouble(int col) {
        if (col < tagBase) {
            return super.getDouble(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getDouble(c);
    }

    @Override
    public float getFloat(int col) {
        if (col < tagBase) {
            return super.getFloat(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getFloat(c);
    }

    @Override
    public byte getGeoByte(int col) {
        if (col < tagBase) {
            return super.getGeoByte(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getGeoByte(c);
    }

    @Override
    public int getGeoInt(int col) {
        if (col < tagBase) {
            return super.getGeoInt(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getGeoInt(c);
    }

    @Override
    public long getGeoLong(int col) {
        if (col < tagBase) {
            return super.getGeoLong(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getGeoLong(c);
    }

    @Override
    public short getGeoShort(int col) {
        if (col < tagBase) {
            return super.getGeoShort(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getGeoShort(c);
    }

    @Override
    public int getIPv4(int col) {
        if (col < tagBase) {
            return super.getIPv4(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getIPv4(c);
    }

    @Override
    public int getInt(int col) {
        if (col < tagBase) {
            return super.getInt(col);
        }
        final int t = col - tagBase;
        if (dynamicSymbolDicts != null) {
            final CastToSymbolDictionary dict = dynamicSymbolDicts.getQuick(t);
            if (dict != null) {
                final CharSequence sym = getSymA(col);
                return sym != null ? dict.intern(sym) : SymbolTable.VALUE_IS_NULL;
            }
        }
        final boolean hm = hasMaster();
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final int ctTag = c - ct.getTagBase();
            if (ct.hasDynamicSymbolTag(ctTag)) {
                return r.getInt(c);
            }
            final boolean useMaster = ct.useMasterForTag();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getInt(c);
    }

    @Override
    public Interval getInterval(int col) {
        if (col < tagBase) {
            return super.getInterval(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getInterval(c);
    }

    @Override
    public long getLong(int col) {
        if (col < tagBase) {
            return super.getLong(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getLong(c);
    }

    @Override
    public long getLong128Hi(int col) {
        if (col < tagBase) {
            return super.getLong128Hi(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getLong128Hi(c);
    }

    @Override
    public long getLong128Lo(int col) {
        if (col < tagBase) {
            return super.getLong128Lo(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getLong128Lo(c);
    }

    @Override
    public void getLong256(int col, CharSink<?> sink) {
        if (col < tagBase) {
            super.getLong256(col, sink);
            return;
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        r.getLong256(c, sink);
    }

    @Override
    public Long256 getLong256A(int col) {
        if (col < tagBase) {
            return super.getLong256A(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getLong256A(c);
    }

    @Override
    public Long256 getLong256B(int col) {
        if (col < tagBase) {
            return super.getLong256B(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getLong256B(c);
    }

    @Override
    public Record getRecord(int col) {
        if (col < tagBase) {
            return super.getRecord(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getRecord(c);
    }

    @Override
    public short getShort(int col) {
        if (col < tagBase) {
            return super.getShort(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getShort(c);
    }

    @Override
    public CharSequence getStrA(int col) {
        if (col < tagBase) {
            return super.getStrA(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getStrA(c);
    }

    @Override
    public CharSequence getStrB(int col) {
        if (col < tagBase) {
            return super.getStrB(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getStrB(c);
    }

    @Override
    public int getStrLen(int col) {
        if (col < tagBase) {
            return super.getStrLen(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getStrLen(c);
    }

    @Override
    public CharSequence getSymA(int col) {
        if (col < tagBase) {
            return super.getSymA(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        if (tagSpec.isSideString(t, hm)) {
            return r.getStrA(c);
        }
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
            if (ct.isTagString(ctTag, useMaster)) {
                return r.getStrA(c);
            }
        }
        return r.getSymA(c);
    }

    @Override
    public CharSequence getSymB(int col) {
        if (col < tagBase) {
            return super.getSymB(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        if (tagSpec.isSideString(t, hm)) {
            return r.getStrB(c);
        }
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
            if (ct.isTagString(ctTag, useMaster)) {
                return r.getStrB(c);
            }
        }
        return r.getSymB(c);
    }

    @Override
    public int getTagBase() {
        return tagBase;
    }

    @Override
    public long getTimestamp(int col) {
        if (col < tagBase) {
            return super.getTimestamp(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getTimestamp(c);
    }

    @Override
    public Utf8Sequence getVarcharA(int col) {
        if (col < tagBase) {
            return super.getVarcharA(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getVarcharA(c);
    }

    @Override
    public Utf8Sequence getVarcharB(int col) {
        if (col < tagBase) {
            return super.getVarcharB(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getVarcharB(c);
    }

    @Override
    public int getVarcharSize(int col) {
        if (col < tagBase) {
            return super.getVarcharSize(col);
        }
        final boolean hm = hasMaster();
        final int t = col - tagBase;
        int c = hm ? tagSpec.getMasterCol(t) : tagSpec.getSlaveCol(t);
        Record r = hm ? master : slave;
        while (r instanceof CoalescedTagRecord ct && c >= ct.getTagBase()) {
            final boolean useMaster = ct.useMasterForTag();
            final int ctTag = c - ct.getTagBase();
            c = ct.nextTagCol(ctTag, useMaster);
            r = ct.nextTagRecord(useMaster);
        }
        return r.getVarcharSize(c);
    }

    @Override
    public boolean hasDynamicSymbolTag(int tagIndex) {
        return dynamicSymbolDicts != null && dynamicSymbolDicts.getQuick(tagIndex) != null;
    }

    @Override
    public boolean isTagString(int tagIndex, boolean useMaster) {
        return tagSpec.isSideString(tagIndex, useMaster);
    }

    @Override
    public int nextTagCol(int tagIndex, boolean useMaster) {
        return useMaster ? tagSpec.getMasterCol(tagIndex) : tagSpec.getSlaveCol(tagIndex);
    }

    @Override
    public Record nextTagRecord(boolean useMaster) {
        return useMaster ? master : slave;
    }

    @Override
    public boolean useMasterForTag() {
        return hasMaster();
    }
}
