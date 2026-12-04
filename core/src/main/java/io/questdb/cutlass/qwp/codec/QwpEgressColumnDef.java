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

import java.nio.charset.StandardCharsets;

/**
 * Flyweight definition of one result-set column: name, QuestDB column type,
 * and the derived QWP wire type code. For decimal types the scale is recorded;
 * for geohash types the precision in bits; for interval types the unit of the
 * bounds; and on a version 3 connection, the type detail the column's
 * descriptor carries in the schema.
 */
public class QwpEgressColumnDef {
    /**
     * {@link #getTypeDetail()} of a column whose descriptor ends at its type code.
     */
    public static final int NO_TYPE_DETAIL = -1;
    private static final byte[] EMPTY_NAME = new byte[0];
    private byte intervalUnit; // interval only
    private String name;
    /**
     * UTF-8 encoded {@link #name}, cached at {@link #of} time so the schema writer
     * doesn't have to re-encode per emit (and worst-case-size estimation can match the
     * real encoded length without a second allocation).
     */
    private byte[] nameUtf8 = new byte[0];
    private int precisionBits; // geohash only
    private int questdbColumnType;
    private int scale; // decimal only
    private int typeDetail = NO_TYPE_DETAIL;
    private byte wireType;

    public byte getIntervalUnit() {
        return intervalUnit;
    }

    public String getName() {
        return name;
    }

    public byte[] getNameUtf8() {
        return nameUtf8;
    }

    public int getPrecisionBits() {
        return precisionBits;
    }

    public int getQuestdbColumnType() {
        return questdbColumnType;
    }

    public int getScale() {
        return scale;
    }

    /**
     * Returns the byte the column's descriptor carries after its type code in
     * the schema of a query result on a version 3 connection: the precision of
     * a DECIMAL column, 1 to 76, or the number of dimensions of an array
     * column, 1 to 32, 0 when its type leaves them open. Returns
     * {@link #NO_TYPE_DETAIL} for every other column, and for every column of
     * a version 1 connection.
     */
    public int getTypeDetail() {
        return typeDetail;
    }

    public byte getWireType() {
        return wireType;
    }

    /**
     * Defines the column as a connection that negotiated QWP version 1 sends it.
     */
    public void of(String name, int questdbColumnType) {
        of(name, questdbColumnType, QwpConstants.VERSION);
    }

    /**
     * Defines the column as a connection that negotiated {@code version} sends
     * it, see {@link QwpColumnTypeMapper#toWireType(int, byte)}.
     */
    public void of(String name, int questdbColumnType, byte version) {
        this.name = name;
        this.nameUtf8 = name == null ? EMPTY_NAME : name.getBytes(StandardCharsets.UTF_8);
        this.questdbColumnType = questdbColumnType;
        this.wireType = QwpColumnTypeMapper.toWireType(questdbColumnType, version);
        this.intervalUnit = wireType == QwpConstants.TYPE_INTERVAL
                ? QwpColumnTypeMapper.toIntervalUnit(questdbColumnType)
                : 0;
        if (wireType == QwpConstants.TYPE_DECIMAL64
                || wireType == QwpConstants.TYPE_DECIMAL128
                || wireType == QwpConstants.TYPE_DECIMAL256) {
            this.scale = ColumnType.getDecimalScale(questdbColumnType);
        } else {
            this.scale = 0;
        }
        if (wireType == QwpConstants.TYPE_GEOHASH) {
            this.precisionBits = ColumnType.getGeoHashBits(questdbColumnType);
        } else {
            this.precisionBits = 0;
        }
        this.typeDetail = version < QwpConstants.VERSION_3
                ? NO_TYPE_DETAIL
                : typeDetail(questdbColumnType, wireType);
    }

    private static int typeDetail(int questdbColumnType, byte wireType) {
        return switch (wireType) {
            case QwpConstants.TYPE_DECIMAL64, QwpConstants.TYPE_DECIMAL128, QwpConstants.TYPE_DECIMAL256 ->
                    ColumnType.getDecimalPrecision(questdbColumnType);
            case QwpConstants.TYPE_DOUBLE_ARRAY, QwpConstants.TYPE_LONG_ARRAY -> {
                // An array type with weak dimensions, such as the type of an
                // array bind variable, leaves the count open: 0 on the wire.
                final int dimensions = ColumnType.decodeKnownArrayDimensionality(questdbColumnType);
                yield dimensions > 0 ? dimensions : 0;
            }
            default -> NO_TYPE_DETAIL;
        };
    }
}
