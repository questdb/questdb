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

package io.questdb.test.cairo.arr;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.arr.BorrowedFlatArrayView;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class BorrowedArrayBoundsTest extends AbstractTest {

    @Test
    public void testFourArgOfRejectsInvalidTypeSizeAndPointers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long shapeSize = 2L * Integer.BYTES;
            final long valuesSize = 6L * Double.BYTES;
            final long shapeAddr = Unsafe.malloc(shapeSize, MemoryTag.NATIVE_DEFAULT);
            final long valuesAddr = Unsafe.malloc(valuesSize, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.putInt(shapeAddr, 2);
                Unsafe.putInt(shapeAddr + Integer.BYTES, 3);
                final int type2d = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
                final BorrowedArray array = new BorrowedArray();

                // Valid binding succeeds.
                array.of(type2d, shapeAddr, valuesAddr, (int) valuesSize);
                Assert.assertEquals(6, array.getFlatViewLength());

                // Null shape pointer.
                assertThrowsCairo(() -> array.of(type2d, 0, valuesAddr, (int) valuesSize), "shape address is null");

                // Non-array column type and weak-dimensionality array type (must reject under both -ea and -da).
                assertThrowsCairo(() -> array.of(ColumnType.DOUBLE, shapeAddr, valuesAddr, (int) valuesSize), "invalid array column type");
                final int weakDouble1d = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, false);
                assertThrowsCairo(() -> array.of(weakDouble1d, shapeAddr, valuesAddr, (int) valuesSize), "invalid array column type");

                // Element types with sizeOf(elemType) <= 0 (e.g., NULL / STRING) must reject before arithmetic.
                final int null1d = ColumnType.encodeArrayType(ColumnType.NULL, 1, false);
                final int str1d = ColumnType.encodeArrayType(ColumnType.STRING, 1, false);
                assertThrowsCairo(() -> array.of(null1d, shapeAddr, valuesAddr, 0), "unsupported array element type");
                assertThrowsCairo(() -> array.of(str1d, shapeAddr, valuesAddr, 0), "unsupported array element type");

                // Failed calls must not corrupt previously bound valid state.
                Assert.assertEquals(type2d, array.getType());
                Assert.assertEquals(6, array.getFlatViewLength());

                // Negative value size.
                assertThrowsCairo(() -> array.of(type2d, shapeAddr, valuesAddr, -1), "invalid array value size");

                // Truncated or oversized value size relative to shape product.
                assertThrowsCairo(() -> array.of(type2d, shapeAddr, valuesAddr, (int) valuesSize - Double.BYTES), "value size mismatch");
                assertThrowsCairo(() -> array.of(type2d, shapeAddr, valuesAddr, (int) valuesSize + Double.BYTES), "value size mismatch");

                // Null value pointer for non-empty shape.
                assertThrowsCairo(() -> array.of(type2d, shapeAddr, 0, (int) valuesSize), "value address is null");

                // Reuse non-empty BorrowedArray with an empty shape (valueSize == 0, valuePtr == 0):
                // flat view must be reset so stale pointers from the prior binding are never retained.
                Unsafe.putInt(shapeAddr, 0);
                Unsafe.putInt(shapeAddr + Integer.BYTES, 3);
                array.of(type2d, shapeAddr, 0, 0);
                Assert.assertTrue(array.isEmpty());
                Assert.assertEquals(0, array.getFlatViewLength());
                Assert.assertEquals(0, array.getFlatViewOffset());
                final BorrowedFlatArrayView flatView = (BorrowedFlatArrayView) array.flatView();
                Assert.assertEquals(0L, flatView.ptr());
                Assert.assertEquals(0, flatView.length());
                Assert.assertEquals(0, flatView.size());
            } finally {
                Unsafe.free(shapeAddr, shapeSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(valuesAddr, valuesSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testSixArgOfRejectsOutOfBoundsAuxDataAndShapeEntries() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long auxSize = 2L * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
            final long dataSize = 64L;
            final long auxAddr = Unsafe.malloc(auxSize, MemoryTag.NATIVE_DEFAULT);
            final long dataAddr = Unsafe.malloc(dataSize, MemoryTag.NATIVE_DEFAULT);
            try {
                final int double2d = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
                final int varchar1d = ColumnType.encodeArrayType(ColumnType.VARCHAR, 1, false);
                final BorrowedArray array = new BorrowedArray();

                // Row 0: valid 2x2 DOUBLE array (8 bytes shape + 32 bytes values = 40 bytes at offset 0).
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, 40);
                Unsafe.putInt(auxAddr + Long.BYTES + Integer.BYTES, 0);
                Unsafe.putInt(dataAddr, 2);
                Unsafe.putInt(dataAddr + Integer.BYTES, 2);
                for (int i = 0; i < 4; i++) {
                    Unsafe.putDouble(dataAddr + 8L + (long) i * Double.BYTES, i + 1.5);
                }
                array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0);
                Assert.assertEquals(4, array.getFlatViewLength());
                Assert.assertEquals(1.5, array.getDouble(0), 0.0);
                Assert.assertEquals(4.5, array.getDouble(3), 0.0);

                // Row 1: NULL entry (sizeBytes == 0) succeeds.
                final long row1Aux = auxAddr + ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                Unsafe.putLong(row1Aux, 0L);
                Unsafe.putInt(row1Aux + Long.BYTES, 0);
                Unsafe.putInt(row1Aux + Long.BYTES + Integer.BYTES, 0);
                array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 1);
                Assert.assertTrue(array.isNull());

                // Invalid column type, weak-dim type, unsupported elemSize <= 0, and null/out-of-range aux coordinates.
                assertThrowsCairo(() -> array.of(ColumnType.LONG, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "invalid array column type");
                assertThrowsCairo(() -> array.of(ColumnType.LONG, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 1), "invalid array column type");
                final int weakDouble2d = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, false);
                final int weakVarchar = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false);
                // Non-null rows with weak-dim column type have unknown shape header width and must fail.
                assertThrowsCairo(() -> array.of(weakDouble2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "invalid array column type");
                assertThrowsCairo(() -> array.of(weakVarchar, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "invalid array column type");
                // NULL rows (sizeBytes == 0) on weak-dim DOUBLE[] and VARCHAR[] columns have no shape header and return NULL cleanly.
                array.of(weakDouble2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 1);
                Assert.assertTrue(array.isNull());
                array.of(weakVarchar, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 1);
                Assert.assertTrue(array.isNull());
                final int null1d = ColumnType.encodeArrayType(ColumnType.NULL, 1, false);
                final int str1d = ColumnType.encodeArrayType(ColumnType.STRING, 1, false);
                assertThrowsCairo(() -> array.of(null1d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "unsupported array element type");
                assertThrowsCairo(() -> array.of(str1d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "unsupported array element type");
                assertThrowsCairo(() -> array.of(double2d, 0, auxSize, dataAddr, dataAddr + dataSize, 0), "aux pointer or row out of bounds");
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, -1), "aux pointer or row out of bounds");
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 2), "aux entry out of bounds");
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + 8, dataAddr, dataAddr + dataSize, 0), "aux entry out of bounds");

                // Negative entry size in aux vector.
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, -16);
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "invalid array byte size");

                // Data offset + size exceeds dataLim, or null dataAddr.
                Unsafe.putLong(auxAddr, 48L);
                Unsafe.putInt(auxAddr + Long.BYTES, 32);
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "data entry out of bounds");
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, 0, dataSize, 0), "data entry out of bounds");

                // Entry smaller than shape header (2 dims = 8 bytes > 4 bytes).
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, 4);
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "shape exceeds entry size");

                // Shape product exceeds entry byte size (e.g. declared 4x4 = 128 bytes of doubles in 40-byte entry).
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, 40);
                Unsafe.putInt(dataAddr, 4);
                Unsafe.putInt(dataAddr + Integer.BYTES, 4);
                assertThrowsCairo(() -> array.of(double2d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "values exceed entry size");

                // VARCHAR array offset table exceeds entry byte size (10 elements = 40 offset bytes in 20-byte entry).
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, 20);
                Unsafe.putInt(dataAddr, 10);
                assertThrowsCairo(() -> array.of(varchar1d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "offset table exceeds entry size");

                // Valid VARCHAR array entry succeeds.
                Unsafe.putInt(dataAddr, 2);
                Unsafe.putInt(dataAddr + 4, 0);
                Unsafe.putInt(dataAddr + 8, 0);
                array.of(varchar1d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0);
                Assert.assertEquals(2, array.getFlatViewLength());

                // Empty 3D array whose leading dimensions' product exceeds maxElemCount,
                // e.g. (100_000_000, 100_000_000, 0), is valid and has flatViewLength == 0.
                final int double3d = ColumnType.encodeArrayType(ColumnType.DOUBLE, 3);
                Unsafe.putLong(auxAddr, 0L);
                Unsafe.putInt(auxAddr + Long.BYTES, 16); // 3 ints padded to 8-byte alignment
                Unsafe.putInt(dataAddr, 100_000_000);
                Unsafe.putInt(dataAddr + Integer.BYTES, 100_000_000);
                Unsafe.putInt(dataAddr + 2 * Integer.BYTES, 0);
                array.of(double3d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0);
                Assert.assertTrue(array.isEmpty());
                Assert.assertEquals(0, array.getFlatViewLength());
                Assert.assertEquals(100_000_000, array.getDimLen(0));
                Assert.assertEquals(100_000_000, array.getDimLen(1));
                Assert.assertEquals(0, array.getDimLen(2));

                // Same 3D empty shape through the 4-arg of().
                array.of(double3d, dataAddr, 0, 0);
                Assert.assertTrue(array.isEmpty());
                Assert.assertEquals(0, array.getFlatViewLength());

                // Without a trailing 0 dimension, the product exceeds maxElemCount and must fail.
                Unsafe.putInt(dataAddr + 2 * Integer.BYTES, 1);
                assertThrowsCairo(() -> array.of(double3d, auxAddr, auxAddr + auxSize, dataAddr, dataAddr + dataSize, 0), "array is too large");
                assertThrowsCairo(() -> array.of(double3d, dataAddr, 0, 0), "array is too large");

                // Trailing negative or out-of-range dimensions must still be rejected even after overflow or zero.
                Unsafe.putInt(dataAddr + 2 * Integer.BYTES, -1);
                assertThrowsCairo(() -> array.of(double3d, dataAddr, 0, 0), "dimension length must not be negative");
                Unsafe.putInt(dataAddr + 2 * Integer.BYTES, BorrowedArray.DIM_MAX_LEN + 1);
                assertThrowsCairo(() -> array.of(double3d, dataAddr, 0, 0), "dimension length out of range");
                Unsafe.putInt(dataAddr, 0);
                assertThrowsCairo(() -> array.of(double3d, dataAddr, 0, 0), "dimension length out of range");
            } finally {
                Unsafe.free(auxAddr, auxSize, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(dataAddr, dataSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void assertThrowsCairo(Runnable action, String expectedSubstring) {
        try {
            action.run();
            Assert.fail("expected CairoException containing: " + expectedSubstring);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), expectedSubstring);
        }
    }
}
