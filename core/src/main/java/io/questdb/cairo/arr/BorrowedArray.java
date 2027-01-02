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

package io.questdb.cairo.arr;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.std.DirectIntSlice;
import io.questdb.std.Mutable;
import io.questdb.std.Unsafe;

import static io.questdb.cairo.arr.ArrayTypeDriver.bytesToSkipForAlignment;

public class BorrowedArray extends MutableArray implements Mutable {
    // Helper object used during init
    private final DirectIntSlice borrowedShape = new DirectIntSlice();

    public BorrowedArray() {
        this.flatView = new BorrowedFlatArrayView();
    }

    /**
     * Resets to an invalid array, flat view included. {@link #ofNull()} relies on that: a column reuses one
     * instance for all its rows, and {@link #arrayEquals(ArrayView)} compares the flat view lengths of two NULLs.
     */
    @Override
    public void clear() {
        this.type = ColumnType.UNDEFINED;
        borrowedFlatView().reset();
        flatViewLength = 0;
        flatViewOffset = 0;
        shape.clear();
        strides.clear();
    }

    public BorrowedArray of(int columnType, long auxAddr, long auxLim, long dataAddr, long dataLim, long rowNum) {
        if (!ColumnType.isArray(columnType)) {
            throw CairoException.nonCritical()
                    .put("invalid array column type [columnType=").put(columnType).put(']');
        }
        if (auxAddr == 0 || rowNum < 0 || rowNum > (Long.MAX_VALUE >>> 4)) {
            throw CairoException.nonCritical()
                    .put("array aux pointer or row out of bounds [auxAddr=").put(auxAddr)
                    .put(", rowNum=").put(rowNum)
                    .put(']');
        }
        final long rowOffset = ArrayTypeDriver.getAuxVectorOffsetStatic(rowNum);
        final long auxAvailable = auxLim - auxAddr;
        if (auxLim < auxAddr || auxAvailable < ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES
                || rowOffset > auxAvailable - ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES) {
            throw CairoException.nonCritical()
                    .put("array aux entry out of bounds [rowOffset=").put(rowOffset)
                    .put(", auxSize=").put(auxAvailable)
                    .put(']');
        }
        final long crcAndOffset = Unsafe.getLong(auxAddr + rowOffset);
        final long sizeBytes = Unsafe.getInt(auxAddr + rowOffset + Long.BYTES);
        if (sizeBytes < 0) {
            throw CairoException.nonCritical()
                    .put("invalid array byte size [sizeBytes=").put(sizeBytes)
                    .put(']');
        }
        if (sizeBytes == 0) {
            ofNull();
            return this;
        }
        final int dims = ColumnType.decodeKnownArrayDimensionality(columnType);
        if (dims < 1 || dims > ColumnType.ARRAY_NDIMS_LIMIT) {
            throw CairoException.nonCritical()
                    .put("invalid array column type [columnType=").put(columnType).put(']');
        }

        final short elemType = ColumnType.decodeArrayElementType(columnType);
        final int elemSize = ColumnType.sizeOf(elemType);
        if (elemType != ColumnType.UNDEFINED && elemType != ColumnType.VARCHAR && elemSize <= 0) {
            throw CairoException.nonCritical()
                    .put("unsupported array element type [elemType=").put(elemType)
                    .put(']');
        }

        final long offset = crcAndOffset & ArrayTypeDriver.OFFSET_MAX;
        final long dataAvailable = dataLim - dataAddr;
        if (dataAddr == 0 || dataLim < dataAddr || offset > dataAvailable || sizeBytes > dataAvailable - offset) {
            throw CairoException.nonCritical()
                    .put("array data entry out of bounds [offset=").put(offset)
                    .put(", sizeBytes=").put(sizeBytes)
                    .put(", dataSize=").put(dataAvailable)
                    .put(']');
        }
        final long shapeBytes = (long) dims * Integer.BYTES;
        if (shapeBytes > sizeBytes) {
            throw CairoException.nonCritical()
                    .put("array shape exceeds entry size [shapeBytes=").put(shapeBytes)
                    .put(", sizeBytes=").put(sizeBytes)
                    .put(']');
        }
        final long dataEntryPtr = dataAddr + offset;
        final int expectedFlatLen = validateShapeAndFlatLen(dataEntryPtr, dims);

        final long unalignedValuesOffset = offset + shapeBytes;
        final long valuesPtr;
        if (elemType == ColumnType.UNDEFINED) {
            if (expectedFlatLen != 0) {
                throw CairoException.nonCritical()
                        .put("undefined array element type has non-zero length [flatViewLength=").put(expectedFlatLen)
                        .put(']');
            }
            valuesPtr = 0;
        } else if (elemType == ColumnType.VARCHAR) {
            final long offsetTableBytes = (long) expectedFlatLen * Integer.BYTES;
            if (offsetTableBytes > sizeBytes - shapeBytes) {
                throw CairoException.nonCritical()
                        .put("varchar array offset table exceeds entry size [offsetTableBytes=").put(offsetTableBytes)
                        .put(", sizeBytes=").put(sizeBytes)
                        .put(']');
            }
            valuesPtr = dataAddr + unalignedValuesOffset;
        } else {
            final long bytesToSkipForAlignment = bytesToSkipForAlignment(unalignedValuesOffset, elemSize);
            final long valuesRelOffset = shapeBytes + bytesToSkipForAlignment;
            final long valuesBytes = (long) expectedFlatLen * elemSize;
            if (valuesRelOffset > sizeBytes || valuesBytes > sizeBytes - valuesRelOffset) {
                throw CairoException.nonCritical()
                        .put("array values exceed entry size [valuesRelOffset=").put(valuesRelOffset)
                        .put(", valuesBytes=").put(valuesBytes)
                        .put(", sizeBytes=").put(sizeBytes)
                        .put(']');
            }
            valuesPtr = dataAddr + unalignedValuesOffset + bytesToSkipForAlignment;
        }

        setType(columnType);
        loadShape(dataEntryPtr, dims);
        resetToDefaultStrides();
        flatViewOffset = 0;
        borrowedFlatView().of(valuesPtr, elemType, flatViewLength);
        return this;
    }

    public BorrowedArray of(int columnType, long shapeAddr, long valuePtr, int valueSize) {
        if (shapeAddr == 0) {
            throw CairoException.nonCritical().put("array shape address is null");
        }
        final int dims = ColumnType.decodeKnownArrayDimensionality(columnType);
        if (dims < 1 || dims > ColumnType.ARRAY_NDIMS_LIMIT) {
            throw CairoException.nonCritical()
                    .put("invalid array column type [columnType=").put(columnType).put(']');
        }
        if (valueSize < 0) {
            throw CairoException.nonCritical().put("invalid array value size [valueSize=").put(valueSize).put(']');
        }
        final short elemType = ColumnType.decodeArrayElementType(columnType);
        final int elemSize = ColumnType.sizeOf(elemType);
        if (elemSize <= 0) {
            throw CairoException.nonCritical()
                    .put("unsupported array element type [elemType=").put(elemType)
                    .put(']');
        }
        final int expectedFlatLen = validateShapeAndFlatLen(shapeAddr, dims);
        final long expectedValueSize = (long) elemSize * expectedFlatLen;
        if (expectedValueSize != valueSize) {
            throw CairoException.nonCritical()
                    .put("array value size mismatch [expected=").put(expectedValueSize)
                    .put(", actual=").put(valueSize)
                    .put(']');
        }
        if (expectedFlatLen > 0 && valuePtr == 0) {
            throw CairoException.nonCritical().put("array value address is null");
        }

        setType(columnType);
        loadShape(shapeAddr, dims);
        resetToDefaultStrides();
        flatViewOffset = 0;
        if (isEmpty()) {
            borrowedFlatView().reset();
        } else {
            borrowedFlatView().of(valuePtr, elemType, flatViewLength);
        }
        return this;
    }

    private static int validateShapeAndFlatLen(long shapeAddr, int nDims) {
        final int maxElemCount = Integer.MAX_VALUE >> 3;
        boolean hasZero = false;
        boolean overflow = false;
        long total = 1L;
        for (int i = 0; i < nDims; i++) {
            final int dimLen = Unsafe.getInt(shapeAddr + (long) i * Integer.BYTES);
            if (dimLen < 0) {
                throw CairoException.nonCritical()
                        .put("dimension length must not be negative [dim=").put(i)
                        .put(", dimLen=").put(dimLen)
                        .put(']');
            }
            if (dimLen > DIM_MAX_LEN) {
                throw CairoException.nonCritical()
                        .put("dimension length out of range [dim=").put(i)
                        .put(", dimLen=").put(dimLen)
                        .put(", maxLen=").put(DIM_MAX_LEN)
                        .put(']');
            }
            if (dimLen == 0) {
                hasZero = true;
            } else if (!hasZero && !overflow) {
                total *= dimLen;
                if (total > maxElemCount) {
                    overflow = true;
                }
            }
        }
        if (hasZero) {
            return 0;
        }
        if (overflow) {
            throw CairoException.nonCritical()
                    .put("array is too large [maxElemCount=").put(maxElemCount)
                    .put(']');
        }
        return (int) total;
    }

    public BorrowedArray of(BorrowedArray other) {
        this.type = other.type;
        this.shape.clear();
        this.strides.clear();
        this.shape.addAll(other.shape);
        this.strides.addAll(other.strides);
        this.flatViewLength = other.flatViewLength;
        this.flatViewOffset = other.flatViewOffset;
        this.borrowedFlatView().of(other.borrowedFlatView());
        return this;
    }

    /**
     * Sets to a null array.
     */
    public void ofNull() {
        clear();
        type = ColumnType.NULL;
    }


    private void loadShape(long shapeAddr, int nDims) {
        borrowedShape.of(shapeAddr, nDims);
        try {
            for (int i = 0; i < nDims; i++) {
                setDimLen(i, borrowedShape.get(i));
            }
        } finally {
            borrowedShape.reset();
        }
    }
}
