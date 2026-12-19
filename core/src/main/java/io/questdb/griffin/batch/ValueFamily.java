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

/**
 * The value class of a SQL type: the protocol through which a kernel reads and computes its values. {@link #of} is the
 * engine's classifier of value classes; a compiler that treats the classes differently switches over the family, so
 * that a family no switch handles fails to compile.
 */
enum ValueFamily {
    /** BOOLEAN, BYTE, SHORT, CHAR, INT, LONG, DATE, TIMESTAMP, FLOAT, DOUBLE and IPv4: bits of a {@link FixedWidthKernel}. */
    PRIMITIVE,
    /** A GEOHASH of any precision: bits of a {@link FixedWidthKernel}, NULL as {@link FixedBits#nullOf}. */
    GEOHASH,
    /** DECIMAL8 to DECIMAL64: the unscaled bits of a {@link FixedWidthKernel}, NULL as {@link FixedBits#nullOf}. */
    FIXED_DECIMAL,
    /** DECIMAL128 and DECIMAL256: a {@link DecimalKernel}. */
    DECIMAL,
    /** STRING and VARCHAR: a {@link TextKernel}. */
    TEXT,
    /** SYMBOL: keys and their text, a {@link BatchSymbolKeys} that is a {@link TextKernel}. */
    SYMBOL,
    /** BINARY: the bytes of a {@link TextKernel}. */
    BINARY,
    /** UUID and LONG128: a {@link Value128Kernel}. */
    VALUE128,
    /** LONG256: a {@link Long256Kernel}. */
    LONG256,
    /** INTERVAL: an {@link IntervalKernel}. */
    INTERVAL,
    /** An array of any element type and dimensions: an {@link ArrayKernel}. */
    ARRAY,
    /** NULL, which has no value to read. */
    NULL,
    /** A type no kernel family holds, such as a RECORD, a regclass or a text[]: the value of a function. */
    FUNCTION;

    static ValueFamily of(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT, ColumnType.LONG,
                 ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.IPv4 -> PRIMITIVE;
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> GEOHASH;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> FIXED_DECIMAL;
            case ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> DECIMAL;
            case ColumnType.STRING, ColumnType.VARCHAR -> TEXT;
            case ColumnType.SYMBOL -> SYMBOL;
            case ColumnType.BINARY -> BINARY;
            case ColumnType.UUID, ColumnType.LONG128 -> VALUE128;
            case ColumnType.LONG256 -> LONG256;
            case ColumnType.INTERVAL -> INTERVAL;
            case ColumnType.ARRAY -> ARRAY;
            case ColumnType.NULL -> NULL;
            default -> FUNCTION;
        };
    }

    /** Whether a value of the family is the bits of a {@link FixedWidthKernel}. */
    boolean isFixedWidth() {
        return this == PRIMITIVE || this == GEOHASH || this == FIXED_DECIMAL;
    }

    /** Whether a value of the family reads through a {@link TextKernel}. */
    boolean isText() {
        return this == TEXT || this == SYMBOL || this == BINARY;
    }
}
