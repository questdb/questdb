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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

/**
 * Record of a full-fat ASOF or LT join whose map stores a right-side key column in a type other
 * than the column's own type.
 * <p>
 * The code generator picks a key type for every key pair, the map key stores the pair in that type,
 * and the join exposes each right-side key column from the map key. When the pair compares different
 * types, the right-side key copier converts the value for the comparison:
 * <ul>
 *     <li>it writes a STRING column compared with a VARCHAR column as VARCHAR;</li>
 *     <li>it writes a TIMESTAMP or TIMESTAMP_NS column in a mixed-precision pair or group as an
 *     exact signed 128-bit nanosecond key (LONG128);</li>
 *     <li>it writes a SYMBOL column compared with the same column of the same table as its symbol
 *     key, while {@link SymbolWrapOverJoinRecord} reads a SYMBOL key column as the symbol string.</li>
 *     <li>it writes a SYMBOL column compared with a SYMBOL column as VARCHAR when the pair shares a
 *     column, directly or through other pairs, with a pair that compares VARCHAR: the copier writes
 *     a column once, in the widest key type of its group.</li>
 * </ul>
 * The join metadata keeps the column's own type, so this record reads such a column in the stored
 * type and returns it in the column's own type. It reads every other column as
 * {@link SymbolWrapOverJoinRecord} does, and the join creates it only when the map needs it.
 * <p>
 * The join exposes a right-side SYMBOL key column as SYMBOL only when its exposed pair compares it
 * with a left-side SYMBOL column. {@link SymbolWrapOverJoinRecord#getInt(int)} and the cursor's
 * symbol tables read that left-side column, which holds the same value on a matched row, so only
 * the symbol string comes from the map.
 */
final class ConvertedKeyJoinRecord extends SymbolWrapOverJoinRecord {
    static final byte NO_CONVERSION = 0;
    static final byte STRING_AS_VARCHAR = 1;
    static final byte SYMBOL_AS_KEY = 2;
    static final byte SYMBOL_AS_VARCHAR = 3;
    static final byte TIMESTAMP_MICRO_AS_EXACT_NANOS = 4;
    static final byte TIMESTAMP_NANO_AS_EXACT_NANOS = 5;
    private final byte[] conversions;
    // index of the first exposed key column in this record
    private final int keySplit;
    private final ObjList<StringSink> utf16SinksA;
    private final ObjList<StringSink> utf16SinksB;

    ConvertedKeyJoinRecord(
            int masterSlaveSplit,
            Record nullRecord,
            int slaveValuesKeysSplit,
            ColumnFilter keyColumnsToMaster,
            byte[] conversions
    ) {
        super(masterSlaveSplit, nullRecord, slaveValuesKeysSplit, keyColumnsToMaster);
        this.conversions = conversions;
        this.keySplit = masterSlaveSplit + slaveValuesKeysSplit;
        final int keyCount = conversions.length;
        this.utf16SinksA = new ObjList<>(keyCount);
        this.utf16SinksB = new ObjList<>(keyCount);
        for (int k = 0; k < keyCount; k++) {
            final boolean isDecodedFromVarchar = conversions[k] == STRING_AS_VARCHAR || conversions[k] == SYMBOL_AS_VARCHAR;
            utf16SinksA.add(isDecodedFromVarchar ? new StringSink() : null);
            utf16SinksB.add(isDecodedFromVarchar ? new StringSink() : null);
        }
    }

    @Override
    public long getLong(int col) {
        final int key = col - keySplit;
        if (key >= 0 && slave != nullRecord) {
            final byte conversion = conversions[key];
            if (conversion == TIMESTAMP_MICRO_AS_EXACT_NANOS) {
                final int slaveCol = col - split;
                return RecordSinkFactory.decodeMicrosFromExactNanos(slave.getLong128Lo(slaveCol), slave.getLong128Hi(slaveCol));
            }
            if (conversion == TIMESTAMP_NANO_AS_EXACT_NANOS) {
                return slave.getLong128Lo(col - split);
            }
        }
        return super.getLong(col);
    }

    @Override
    public CharSequence getStrA(int col) {
        final int key = col - keySplit;
        if (key >= 0 && conversions[key] == STRING_AS_VARCHAR && slave != nullRecord) {
            return toUtf16(slave.getVarcharA(col - split), utf16SinksA.getQuick(key));
        }
        return super.getStrA(col);
    }

    @Override
    public CharSequence getStrB(int col) {
        final int key = col - keySplit;
        if (key >= 0 && conversions[key] == STRING_AS_VARCHAR && slave != nullRecord) {
            return toUtf16(slave.getVarcharB(col - split), utf16SinksB.getQuick(key));
        }
        return super.getStrB(col);
    }

    @Override
    public int getStrLen(int col) {
        final int key = col - keySplit;
        if (key >= 0 && conversions[key] == STRING_AS_VARCHAR && slave != nullRecord) {
            return TableUtils.lengthOf(toUtf16(slave.getVarcharA(col - split), utf16SinksA.getQuick(key)));
        }
        return super.getStrLen(col);
    }

    @Override
    public CharSequence getSymA(int col) {
        final int key = col - keySplit;
        if (key >= 0) {
            final byte conversion = conversions[key];
            if (conversion == SYMBOL_AS_KEY) {
                // the map record resolves the symbol key through the right-side symbol table
                return slave.getSymA(col - split);
            }
            if (conversion == SYMBOL_AS_VARCHAR && slave != nullRecord) {
                return toUtf16(slave.getVarcharA(col - split), utf16SinksA.getQuick(key));
            }
        }
        return super.getSymA(col);
    }

    @Override
    public CharSequence getSymB(int col) {
        final int key = col - keySplit;
        if (key >= 0) {
            final byte conversion = conversions[key];
            if (conversion == SYMBOL_AS_KEY) {
                return slave.getSymB(col - split);
            }
            if (conversion == SYMBOL_AS_VARCHAR && slave != nullRecord) {
                return toUtf16(slave.getVarcharB(col - split), utf16SinksB.getQuick(key));
            }
        }
        return super.getSymB(col);
    }

    @Override
    public long getTimestamp(int col) {
        final int key = col - keySplit;
        if (key >= 0 && slave != nullRecord) {
            final byte conversion = conversions[key];
            if (conversion == TIMESTAMP_MICRO_AS_EXACT_NANOS) {
                final int slaveCol = col - split;
                return RecordSinkFactory.decodeMicrosFromExactNanos(slave.getLong128Lo(slaveCol), slave.getLong128Hi(slaveCol));
            }
            if (conversion == TIMESTAMP_NANO_AS_EXACT_NANOS) {
                return slave.getLong128Lo(col - split);
            }
        }
        return super.getTimestamp(col);
    }

    private static CharSequence toUtf16(Utf8Sequence utf8, StringSink sink) {
        // the map encodes a STRING or SYMBOL value as UTF-8, so the bytes always decode
        return utf8 != null ? Utf8s.utf8ToUtf16OrView(utf8, sink) : null;
    }

    static byte conversionOf(int columnType, int storedType) {
        if (columnType == storedType) {
            // a self-join on the same SYMBOL column is the only pair that keys the map on the symbol key
            return columnType == ColumnType.SYMBOL ? SYMBOL_AS_KEY : NO_CONVERSION;
        }
        if (columnType == ColumnType.STRING && storedType == ColumnType.VARCHAR) {
            return STRING_AS_VARCHAR;
        }
        if (columnType == ColumnType.SYMBOL && storedType == ColumnType.VARCHAR) {
            return SYMBOL_AS_VARCHAR;
        }
        if (ColumnType.isTimestamp(columnType) && storedType == ColumnType.LONG128) {
            return ColumnType.isTimestampNano(columnType) ? TIMESTAMP_NANO_AS_EXACT_NANOS : TIMESTAMP_MICRO_AS_EXACT_NANOS;
        }
        // SymbolWrapOverJoinRecord reads a SYMBOL key column stored as STRING
        assert columnType == ColumnType.SYMBOL && storedType == ColumnType.STRING
                : "unexpected join key conversion [columnType=" + ColumnType.nameOf(columnType)
                + ", storedType=" + ColumnType.nameOf(storedType) + ']';
        return NO_CONVERSION;
    }
}
