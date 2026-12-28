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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.cairo.ColumnType;
import io.questdb.std.Decimals;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;

/**
 * The values the offset and value families of windows carry, as legacy's functions carry them: a DOUBLE, a LONG, a
 * DATE, a TIMESTAMP, a SYMBOL key or a DECIMAL of any width, each as its bytes. NULL is the type's sentinel; for
 * IGNORE NULLS a DOUBLE that is not finite is NULL too, as legacy's functions skip it.
 */
final class WindowValues {
    private WindowValues() {
    }

    static void copy(int width, long source, long target) {
        switch (width) {
            case 1 -> Unsafe.putByte(target, Unsafe.getByte(source));
            case 2 -> Unsafe.putShort(target, Unsafe.getShort(source));
            case 4 -> Unsafe.putInt(target, Unsafe.getInt(source));
            case 8 -> Unsafe.putLong(target, Unsafe.getLong(source));
            case 16 -> {
                Unsafe.putLong(target, Unsafe.getLong(source));
                Unsafe.putLong(target + 8, Unsafe.getLong(source + 8));
            }
            default -> {
                assert width == 32;
                Unsafe.putLong(target, Unsafe.getLong(source));
                Unsafe.putLong(target + 8, Unsafe.getLong(source + 8));
                Unsafe.putLong(target + 16, Unsafe.getLong(source + 16));
                Unsafe.putLong(target + 24, Unsafe.getLong(source + 24));
            }
        }
    }

    /**
     * Whether the value at {@code address}, of the type tagged {@code tag}, is NULL for IGNORE NULLS and for count(): a
     * VARCHAR is the entry of its value, see {@link AggregateArguments}.
     */
    static boolean isNull(int tag, long address) {
        return switch (tag) {
            case ColumnType.DOUBLE -> !Numbers.isFinite(Unsafe.getDouble(address));
            case ColumnType.INT, ColumnType.SYMBOL -> Unsafe.getInt(address) == Numbers.INT_NULL;
            case ColumnType.VARCHAR -> AggregateArguments.isNullEntry(tag, address);
            case ColumnType.DECIMAL8 -> Unsafe.getByte(address) == Decimals.DECIMAL8_NULL;
            case ColumnType.DECIMAL16 -> Unsafe.getShort(address) == Decimals.DECIMAL16_NULL;
            case ColumnType.DECIMAL32 -> Unsafe.getInt(address) == Decimals.DECIMAL32_NULL;
            case ColumnType.DECIMAL128 -> Unsafe.getLong(address) == Decimals.DECIMAL128_HI_NULL
                    && Unsafe.getLong(address + 8) == Decimals.DECIMAL128_LO_NULL;
            case ColumnType.DECIMAL256 -> Unsafe.getLong(address) == Decimals.DECIMAL256_HH_NULL
                    && Unsafe.getLong(address + 8) == Decimals.DECIMAL256_HL_NULL
                    && Unsafe.getLong(address + 16) == Decimals.DECIMAL256_LH_NULL
                    && Unsafe.getLong(address + 24) == Decimals.DECIMAL256_LL_NULL;
            // LONG, DATE, TIMESTAMP and DECIMAL64
            default -> Unsafe.getLong(address) == Numbers.LONG_NULL;
        };
    }

    static void putNull(int tag, long address) {
        switch (tag) {
            case ColumnType.DOUBLE -> Unsafe.putDouble(address, Double.NaN);
            case ColumnType.INT, ColumnType.SYMBOL -> Unsafe.putInt(address, Numbers.INT_NULL);
            case ColumnType.DECIMAL8 -> Unsafe.putByte(address, Decimals.DECIMAL8_NULL);
            case ColumnType.DECIMAL16 -> Unsafe.putShort(address, Decimals.DECIMAL16_NULL);
            case ColumnType.DECIMAL32 -> Unsafe.putInt(address, Decimals.DECIMAL32_NULL);
            case ColumnType.DECIMAL128 -> {
                Unsafe.putLong(address, Decimals.DECIMAL128_HI_NULL);
                Unsafe.putLong(address + 8, Decimals.DECIMAL128_LO_NULL);
            }
            case ColumnType.DECIMAL256 -> {
                Unsafe.putLong(address, Decimals.DECIMAL256_HH_NULL);
                Unsafe.putLong(address + 8, Decimals.DECIMAL256_HL_NULL);
                Unsafe.putLong(address + 16, Decimals.DECIMAL256_LH_NULL);
                Unsafe.putLong(address + 24, Decimals.DECIMAL256_LL_NULL);
            }
            default -> Unsafe.putLong(address, Numbers.LONG_NULL);
        }
    }

    /**
     * The bytes of a value of {@code type}.
     */
    static int widthOf(int type) {
        return 1 << AggregateArguments.shiftOf(type);
    }
}
