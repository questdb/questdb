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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * The 64 bits a fixed-width kernel carries for a value of a fixed-width SQL type: an integral value sign-extended, a
 * BOOLEAN as 0 or 1, a CHAR as its code, a FLOAT or DOUBLE as its raw bits, a GEOHASH or a DECIMAL of up to 64 bits as
 * its value sign-extended, NULL as the type's sentinel. Reads a value the way the getter of its type reads it.
 */
final class FixedBits {
    private FixedBits() {
    }

    /** The bits of NULL of {@code type}; a type without NULL reads 0. */
    static long nullOf(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.INT -> Numbers.INT_NULL;
            case ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.LONG -> Numbers.LONG_NULL;
            case ColumnType.FLOAT -> Float.floatToRawIntBits(Float.NaN);
            case ColumnType.DOUBLE -> Double.doubleToRawLongBits(Double.NaN);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> GeoHashes.NULL;
            case ColumnType.DECIMAL8 -> Decimals.DECIMAL8_NULL;
            case ColumnType.DECIMAL16 -> Decimals.DECIMAL16_NULL;
            case ColumnType.DECIMAL32 -> Decimals.DECIMAL32_NULL;
            case ColumnType.DECIMAL64 -> Decimals.DECIMAL64_NULL;
            default -> 0;
        };
    }

    /** The value {@code function} computes for {@code record}, null for a row-independent function. */
    static long read(Function function, @Nullable Record record, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DATE -> function.getDate(record);
            case ColumnType.TIMESTAMP -> function.getTimestamp(record);
            case ColumnType.BOOLEAN -> function.getBool(record) ? 1 : 0;
            case ColumnType.BYTE -> function.getByte(record);
            case ColumnType.CHAR -> function.getChar(record);
            case ColumnType.IPv4 -> function.getIPv4(record);
            case ColumnType.SHORT -> function.getShort(record);
            case ColumnType.INT -> function.getInt(record);
            case ColumnType.LONG -> function.getLong(record);
            case ColumnType.FLOAT -> Float.floatToRawIntBits(function.getFloat(record));
            case ColumnType.DOUBLE -> Double.doubleToRawLongBits(function.getDouble(record));
            case ColumnType.GEOBYTE -> function.getGeoByte(record);
            case ColumnType.GEOSHORT -> function.getGeoShort(record);
            case ColumnType.GEOINT -> function.getGeoInt(record);
            case ColumnType.GEOLONG -> function.getGeoLong(record);
            case ColumnType.DECIMAL8 -> function.getDecimal8(record);
            case ColumnType.DECIMAL16 -> function.getDecimal16(record);
            case ColumnType.DECIMAL32 -> function.getDecimal32(record);
            case ColumnType.DECIMAL64 -> function.getDecimal64(record);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }

    /** The value of column {@code column} of {@code record}. */
    static long read(Record record, int column, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.DATE -> record.getDate(column);
            case ColumnType.TIMESTAMP -> record.getTimestamp(column);
            case ColumnType.BOOLEAN -> record.getBool(column) ? 1 : 0;
            case ColumnType.BYTE -> record.getByte(column);
            case ColumnType.CHAR -> record.getChar(column);
            case ColumnType.IPv4 -> record.getIPv4(column);
            case ColumnType.SHORT -> record.getShort(column);
            case ColumnType.INT -> record.getInt(column);
            case ColumnType.LONG -> record.getLong(column);
            case ColumnType.FLOAT -> Float.floatToRawIntBits(record.getFloat(column));
            case ColumnType.DOUBLE -> Double.doubleToRawLongBits(record.getDouble(column));
            case ColumnType.GEOBYTE -> record.getGeoByte(column);
            case ColumnType.GEOSHORT -> record.getGeoShort(column);
            case ColumnType.GEOINT -> record.getGeoInt(column);
            case ColumnType.GEOLONG -> record.getGeoLong(column);
            case ColumnType.DECIMAL8 -> record.getDecimal8(column);
            case ColumnType.DECIMAL16 -> record.getDecimal16(column);
            case ColumnType.DECIMAL32 -> record.getDecimal32(column);
            case ColumnType.DECIMAL64 -> record.getDecimal64(column);
            default -> throw new AssertionError(ColumnType.nameOf(type));
        };
    }
}
