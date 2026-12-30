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
 * The 64 bits a kernel carries for a value of a fixed-width SQL type: an integral value sign-extended, a
 * BOOLEAN as 0 or 1, a CHAR as its code, a FLOAT or DOUBLE as its raw bits, a GEOHASH or a DECIMAL of up to 64 bits as
 * its value sign-extended, NULL as the type's sentinel.
 */
public final class FixedBits {
    private FixedBits() {
    }

    /**
     * Whether {@code type} is a type of at most 64 bits other than a GEOHASH and a DECIMAL.
     */
    public static boolean isPrimitive(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG,
                 ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.IPv4 -> true;
            default -> false;
        };
    }

    /**
     * The value {@code function} computes for {@code record}, null for a row-independent function.
     */
    public static long read(Function function, @Nullable Record record, int type) {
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
}
