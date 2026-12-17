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

package io.questdb.cutlass.qwp.codec;

import io.questdb.cairo.ColumnType;
import io.questdb.cutlass.qwp.protocol.QwpConstants;

/**
 * Maps QuestDB {@link ColumnType} to QWP wire type codes.
 */
public final class QwpColumnTypeMapper {

    private QwpColumnTypeMapper() {
    }

    /**
     * Returns the {@link QwpConstants#TYPE_INTERVAL} unit of an INTERVAL column
     * type: the unit of its bounds.
     *
     * @throws UnsupportedOperationException for an INTERVAL whose bounds have
     *                                       no unit on the wire.
     */
    public static byte toIntervalUnit(int intervalColumnType) {
        return switch (intervalColumnType) {
            case ColumnType.INTERVAL_TIMESTAMP_MICRO -> QwpConstants.INTERVAL_UNIT_MICROS;
            case ColumnType.INTERVAL_TIMESTAMP_NANO -> QwpConstants.INTERVAL_UNIT_NANOS;
            // The lo:hi integer range that slices arrays.
            case ColumnType.INTERVAL_RAW -> QwpConstants.INTERVAL_UNIT_RAW;
            default -> throw unsupported(intervalColumnType);
        };
    }

    /**
     * Maps a QuestDB column type to the corresponding QWP wire type code of a
     * version 1 connection.
     *
     * @throws UnsupportedOperationException if the type is not exportable over QWP.
     */
    public static byte toWireType(int questdbColumnType) {
        return toWireType(questdbColumnType, QwpConstants.VERSION);
    }

    /**
     * Maps a QuestDB column type to the corresponding QWP wire type code of a
     * connection that negotiated {@code version}. INTERVAL, NULL and LONG128
     * columns have a wire type from {@link QwpConstants#VERSION_3} on, and
     * STRING has its own, {@link QwpConstants#TYPE_STRING}, where version 1
     * sends it as VARCHAR.
     *
     * @throws UnsupportedOperationException if the type is not exportable over QWP
     *                                       at that version.
     */
    public static byte toWireType(int questdbColumnType, byte version) {
        short tag = ColumnType.tagOf(questdbColumnType);
        if (tag == ColumnType.TIMESTAMP) {
            return ColumnType.isTimestampNano(questdbColumnType)
                    ? QwpConstants.TYPE_TIMESTAMP_NANOS
                    : QwpConstants.TYPE_TIMESTAMP;
        }
        // Arrays go first: an array type keeps its dimension count in bits that
        // include the flag isGeoHash() reads, so an array of 5 to 8 dimensions,
        // among others, looks like a GEOHASH to it.
        if (ColumnType.isArray(questdbColumnType)) {
            short elementTag = ColumnType.decodeArrayElementType(questdbColumnType);
            return switch (elementTag) {
                case ColumnType.DOUBLE -> QwpConstants.TYPE_DOUBLE_ARRAY;
                case ColumnType.LONG -> QwpConstants.TYPE_LONG_ARRAY;
                default -> throw new UnsupportedOperationException(
                        "QWP egress: unsupported array element type " + ColumnType.nameOf(elementTag));
            };
        }
        if (ColumnType.isGeoHash(questdbColumnType)) {
            return QwpConstants.TYPE_GEOHASH;
        }
        return switch (tag) {
            case ColumnType.BOOLEAN -> QwpConstants.TYPE_BOOLEAN;
            case ColumnType.BYTE -> QwpConstants.TYPE_BYTE;
            case ColumnType.SHORT -> QwpConstants.TYPE_SHORT;
            case ColumnType.CHAR -> QwpConstants.TYPE_CHAR;
            case ColumnType.INT -> QwpConstants.TYPE_INT;
            case ColumnType.IPv4 -> QwpConstants.TYPE_IPV4;
            case ColumnType.LONG -> QwpConstants.TYPE_LONG;
            case ColumnType.DATE -> QwpConstants.TYPE_DATE;
            case ColumnType.FLOAT -> QwpConstants.TYPE_FLOAT;
            case ColumnType.DOUBLE -> QwpConstants.TYPE_DOUBLE;
            // QuestDB STRING and VARCHAR share the wire layout. Version 1 advertises
            // TYPE_VARCHAR for both, and from version 3 on, STRING keeps its own name.
            case ColumnType.STRING -> version < QwpConstants.VERSION_3
                    ? QwpConstants.TYPE_VARCHAR
                    : QwpConstants.TYPE_STRING;
            case ColumnType.VARCHAR -> QwpConstants.TYPE_VARCHAR;
            case ColumnType.SYMBOL -> QwpConstants.TYPE_SYMBOL;
            case ColumnType.LONG128 -> {
                if (version < QwpConstants.VERSION_3) {
                    throw unsupported(questdbColumnType);
                }
                yield QwpConstants.TYPE_LONG128;
            }
            case ColumnType.LONG256 -> QwpConstants.TYPE_LONG256;
            case ColumnType.UUID -> QwpConstants.TYPE_UUID;
            case ColumnType.BINARY -> QwpConstants.TYPE_BINARY;
            // DECIMAL8/16/32 have no wire type of their own; they widen to DECIMAL64,
            // which keeps the column's scale and carries every value they can hold.
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 ->
                    QwpConstants.TYPE_DECIMAL64;
            case ColumnType.DECIMAL128 -> QwpConstants.TYPE_DECIMAL128;
            case ColumnType.DECIMAL256 -> QwpConstants.TYPE_DECIMAL256;
            case ColumnType.INTERVAL -> {
                if (version < QwpConstants.VERSION_3) {
                    throw unsupported(questdbColumnType);
                }
                yield QwpConstants.TYPE_INTERVAL;
            }
            // The type of an untyped NULL, such as the NULL and NaN literals.
            case ColumnType.NULL -> {
                if (version < QwpConstants.VERSION_3) {
                    throw unsupported(questdbColumnType);
                }
                yield QwpConstants.TYPE_NULL;
            }
            default -> throw unsupported(questdbColumnType);
        };
    }

    private static UnsupportedOperationException unsupported(int questdbColumnType) {
        return new UnsupportedOperationException(
                "QWP egress: unsupported column type " + ColumnType.nameOf(questdbColumnType));
    }
}
