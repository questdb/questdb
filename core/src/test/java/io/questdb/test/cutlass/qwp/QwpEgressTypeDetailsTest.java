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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.sql.Record;
import io.questdb.cutlass.qwp.codec.QwpColumnTypeMapper;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressConnSymbolDict;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.std.Decimals;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * The STRING result column type and the column type details of QWP version 3,
 * below the connection: which QuestDB types map to TYPE_STRING at which
 * version, the type detail each column definition records, and the schema
 * bytes {@link QwpResultBatchBuffer} writes. The expected bytes follow the
 * layout of the column descriptor, written out by hand here;
 * {@code QwpEgressTypesExhaustiveTest} reads the same columns through the Java
 * client, and {@code QwpEgressVersionWireTest} pins the bytes of a running
 * server.
 */
public class QwpEgressTypeDetailsTest {
    private static final int DECIMAL_10_2 = ColumnType.getDecimalType(10, 2);
    private static final int DECIMAL_2_1 = ColumnType.getDecimalType(2, 1);
    private static final int DOUBLE_2D = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
    private static final int DOUBLE_WEAK_DIMS = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true);
    // the columns of the schema tests, their values and their bytes
    private static final Object[] SCHEMA_COLUMNS = {
            "s", ColumnType.STRING,
            "v", ColumnType.VARCHAR,
            "d", DECIMAL_10_2,
            "e", DECIMAL_2_1,
            "a", DOUBLE_2D,
            "w", DOUBLE_WEAK_DIMS,
            "l", ColumnType.LONG
    };
    private static final String[] STRINGS = {"", null, "h\u00e9llo"};

    @Test
    public void testArraysOfEveryDimensionCount() {
        // An array type keeps its dimension count in bits that include the
        // GEOHASH flag, which 5 to 8, 13 to 16, 21 to 24 and 29 to 32
        // dimensions set: every count still maps to an array wire type.
        QwpEgressColumnDef def = new QwpEgressColumnDef();
        for (int dimensions = 1; dimensions <= ColumnType.ARRAY_NDIMS_LIMIT; dimensions++) {
            final int doubles = ColumnType.encodeArrayType(ColumnType.DOUBLE, dimensions);
            final int longs = ColumnType.encodeArrayType(ColumnType.LONG, dimensions, false);
            for (byte version : new byte[]{QwpConstants.VERSION, QwpConstants.VERSION_3}) {
                Assert.assertEquals(QwpConstants.TYPE_DOUBLE_ARRAY, QwpColumnTypeMapper.toWireType(doubles, version));
                Assert.assertEquals(QwpConstants.TYPE_LONG_ARRAY, QwpColumnTypeMapper.toWireType(longs, version));
            }
            def.of("a", doubles, QwpConstants.VERSION_3);
            Assert.assertEquals(dimensions, def.getTypeDetail());
            Assert.assertEquals(0, def.getPrecisionBits());
            def.of("a", longs, QwpConstants.VERSION_3);
            Assert.assertEquals(dimensions, def.getTypeDetail());
        }
    }

    @Test
    public void testColumnDefTypeDetail() {
        // version 3: each DECIMAL storage width names its declared precision,
        // the narrow ones too, which the wire widens to DECIMAL64
        assertTypeDetail(ColumnType.getDecimalType(1, 0), QwpConstants.TYPE_DECIMAL64, 1);
        assertTypeDetail(ColumnType.getDecimalType(2, 1), QwpConstants.TYPE_DECIMAL64, 2);
        assertTypeDetail(ColumnType.getDecimalType(3, 0), QwpConstants.TYPE_DECIMAL64, 3);
        assertTypeDetail(ColumnType.getDecimalType(4, 2), QwpConstants.TYPE_DECIMAL64, 4);
        assertTypeDetail(ColumnType.getDecimalType(5, 5), QwpConstants.TYPE_DECIMAL64, 5);
        assertTypeDetail(ColumnType.getDecimalType(9, 3), QwpConstants.TYPE_DECIMAL64, 9);
        assertTypeDetail(ColumnType.getDecimalType(10, 2), QwpConstants.TYPE_DECIMAL64, 10);
        assertTypeDetail(ColumnType.getDecimalType(18, 4), QwpConstants.TYPE_DECIMAL64, 18);
        assertTypeDetail(ColumnType.getDecimalType(19, 0), QwpConstants.TYPE_DECIMAL128, 19);
        assertTypeDetail(ColumnType.getDecimalType(38, 38), QwpConstants.TYPE_DECIMAL128, 38);
        assertTypeDetail(ColumnType.getDecimalType(39, 0), QwpConstants.TYPE_DECIMAL256, 39);
        assertTypeDetail(ColumnType.getDecimalType(76, 76), QwpConstants.TYPE_DECIMAL256, 76);
        // and each array its dimensions, 0 when the type leaves them open
        assertTypeDetail(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), QwpConstants.TYPE_DOUBLE_ARRAY, 1);
        assertTypeDetail(ColumnType.encodeArrayType(ColumnType.DOUBLE, 2), QwpConstants.TYPE_DOUBLE_ARRAY, 2);
        assertTypeDetail(
                ColumnType.encodeArrayType(ColumnType.DOUBLE, ColumnType.ARRAY_NDIMS_LIMIT),
                QwpConstants.TYPE_DOUBLE_ARRAY,
                32
        );
        assertTypeDetail(ColumnType.encodeArrayType(ColumnType.LONG, 3, false), QwpConstants.TYPE_LONG_ARRAY, 3);
        assertTypeDetail(DOUBLE_WEAK_DIMS, QwpConstants.TYPE_DOUBLE_ARRAY, 0);
        // the descriptors of other columns end at the type code
        final int[] typesWithoutDetail = {
                ColumnType.STRING,
                ColumnType.VARCHAR,
                ColumnType.SYMBOL,
                ColumnType.INT,
                ColumnType.LONG,
                ColumnType.TIMESTAMP,
                ColumnType.BINARY,
                ColumnType.getGeoHashTypeWithBits(20),
                ColumnType.INTERVAL_TIMESTAMP_MICRO,
                ColumnType.NULL
        };
        QwpEgressColumnDef def = new QwpEgressColumnDef();
        for (int type : typesWithoutDetail) {
            def.of("c", type, QwpConstants.VERSION_3);
            Assert.assertEquals(ColumnType.nameOf(type), QwpEgressColumnDef.NO_TYPE_DETAIL, def.getTypeDetail());
        }

        // version 1 carries no type detail
        final int[] typesWithDetail = {DECIMAL_2_1, DECIMAL_10_2, ColumnType.getDecimalType(76, 0), DOUBLE_2D, DOUBLE_WEAK_DIMS};
        for (int type : typesWithDetail) {
            def.of("c", type, QwpConstants.VERSION);
            Assert.assertEquals(ColumnType.nameOf(type), QwpEgressColumnDef.NO_TYPE_DETAIL, def.getTypeDetail());
            // as the two-argument form
            def.of("c", type);
            Assert.assertEquals(ColumnType.nameOf(type), QwpEgressColumnDef.NO_TYPE_DETAIL, def.getTypeDetail());
        }

        // a reused definition forgets the detail
        def.of("c", DECIMAL_10_2, QwpConstants.VERSION_3);
        Assert.assertEquals(10, def.getTypeDetail());
        def.of("c", ColumnType.INT, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpEgressColumnDef.NO_TYPE_DETAIL, def.getTypeDetail());
    }

    @Test
    public void testSlicesMatchBatchesOfTheirRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // The server splits a batch that does not fit its send buffer, and
            // ships each slice as a batch of its own rows: the first one with
            // the schema and its type details, the rest without. NULLs make
            // each slice start at a different value.
            final int rowCount = 29;
            String[] strings = new String[rowCount];
            long[] decimals = new long[rowCount];
            for (int r = 0; r < rowCount; r++) {
                strings[r] = r % 4 == 1 ? null : "row " + r + (r % 3 == 0 ? " \u00e9" : "");
                decimals[r] = r % 5 == 2 ? Decimals.DECIMAL64_NULL : r * 100L - 7;
            }
            ObjList<QwpEgressColumnDef> cols = defs(
                    QwpConstants.VERSION_3,
                    "s", ColumnType.STRING,
                    "d", DECIMAL_10_2,
                    "a", DOUBLE_2D
            );
            RowSource rows = new RowSource(strings, decimals, null);
            for (int split = 0; split <= rowCount; split++) {
                try (
                        QwpResultBatchBuffer batch = new QwpResultBatchBuffer();
                        QwpEgressConnSymbolDict dict = new QwpEgressConnSymbolDict()
                ) {
                    batch.beginBatch(cols, null, dict, false);
                    appendRows(batch, rows, 0, rowCount);

                    byte[] head = emitPrefix(batch, split, true);
                    Assert.assertArrayEquals("first " + split + " rows", emit(cols, rows, 0, split, true), head);
                    batch.advanceStartRow(split);
                    byte[] tail = emitPrefix(batch, rowCount - split, false);
                    Assert.assertArrayEquals("rows from " + split, emit(cols, rows, split, rowCount, false), tail);
                }
            }
        });
    }

    @Test
    public void testStringHasWireTypeFromVersion3() {
        // version 1 sends STRING as VARCHAR, as does a connection asking for version 2
        Assert.assertEquals(QwpConstants.TYPE_VARCHAR, QwpColumnTypeMapper.toWireType(ColumnType.STRING, QwpConstants.VERSION));
        Assert.assertEquals(QwpConstants.TYPE_VARCHAR, QwpColumnTypeMapper.toWireType(ColumnType.STRING, QwpConstants.VERSION_2_RETIRED));
        Assert.assertEquals(QwpConstants.TYPE_VARCHAR, QwpColumnTypeMapper.toWireType(ColumnType.STRING));
        Assert.assertEquals(QwpConstants.TYPE_STRING, QwpColumnTypeMapper.toWireType(ColumnType.STRING, QwpConstants.VERSION_3));
        // VARCHAR stays VARCHAR
        for (byte version : new byte[]{QwpConstants.VERSION, QwpConstants.VERSION_3}) {
            Assert.assertEquals(QwpConstants.TYPE_VARCHAR, QwpColumnTypeMapper.toWireType(ColumnType.VARCHAR, version));
        }
        Assert.assertEquals(0x1B, QwpConstants.TYPE_STRING);
        Assert.assertEquals("STRING", QwpConstants.getTypeName(QwpConstants.TYPE_STRING));
    }

    @Test
    public void testVersion1SchemaCarriesNoTypeDetails() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            ObjList<QwpEgressColumnDef> cols = defs(QwpConstants.VERSION, SCHEMA_COLUMNS);
            byte[] actual = emit(cols, schemaRows(), 0, STRINGS.length, true);

            WireWriter expected = new WireWriter();
            expected.tableHeader(STRINGS.length);
            expected.varint(7);
            expected.columnDef("s", QwpConstants.TYPE_VARCHAR);
            expected.columnDef("v", QwpConstants.TYPE_VARCHAR);
            expected.columnDef("d", QwpConstants.TYPE_DECIMAL64);
            expected.columnDef("e", QwpConstants.TYPE_DECIMAL64);
            expected.columnDef("a", QwpConstants.TYPE_DOUBLE_ARRAY);
            expected.columnDef("w", QwpConstants.TYPE_DOUBLE_ARRAY);
            expected.columnDef("l", QwpConstants.TYPE_LONG);
            expected.schemaColumnData();
            Assert.assertArrayEquals(expected.toByteArray(), actual);
        });
    }

    @Test
    public void testVersion3SchemaCarriesTypeDetails() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            ObjList<QwpEgressColumnDef> cols = defs(QwpConstants.VERSION_3, SCHEMA_COLUMNS);
            byte[] actual = emit(cols, schemaRows(), 0, STRINGS.length, true);

            WireWriter expected = new WireWriter();
            expected.tableHeader(STRINGS.length);
            expected.varint(7);
            expected.columnDef("s", QwpConstants.TYPE_STRING);
            expected.columnDef("v", QwpConstants.TYPE_VARCHAR);
            expected.columnDef("d", QwpConstants.TYPE_DECIMAL64).u8(10);
            expected.columnDef("e", QwpConstants.TYPE_DECIMAL64).u8(2);
            expected.columnDef("a", QwpConstants.TYPE_DOUBLE_ARRAY).u8(2);
            expected.columnDef("w", QwpConstants.TYPE_DOUBLE_ARRAY).u8(0);
            expected.columnDef("l", QwpConstants.TYPE_LONG);
            // the column data is the same as on a version 1 connection
            expected.schemaColumnData();
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // a continuation batch carries no schema, so no type details
            actual = emit(cols, schemaRows(), 0, STRINGS.length, false);
            expected = new WireWriter();
            expected.tableHeader(STRINGS.length);
            expected.schemaColumnData();
            Assert.assertArrayEquals(expected.toByteArray(), actual);
        });
    }

    private static void appendRows(QwpResultBatchBuffer batch, RowSource rows, int lo, int hi) {
        for (int r = lo; r < hi; r++) {
            rows.row = r;
            batch.appendRow(rows);
        }
    }

    private static void assertTypeDetail(int columnType, byte expectedWireType, int expectedTypeDetail) {
        QwpEgressColumnDef def = new QwpEgressColumnDef();
        def.of("c", columnType, QwpConstants.VERSION_3);
        String typeName = ColumnType.nameOf(columnType);
        Assert.assertEquals(typeName, expectedWireType, def.getWireType());
        Assert.assertEquals(typeName, expectedTypeDetail, def.getTypeDetail());
    }

    /**
     * Column definitions of a connection that negotiated {@code version}, from
     * name and QuestDB type pairs.
     */
    private static ObjList<QwpEgressColumnDef> defs(byte version, Object... nameTypePairs) {
        ObjList<QwpEgressColumnDef> cols = new ObjList<>();
        for (int i = 0; i < nameTypePairs.length; i += 2) {
            QwpEgressColumnDef def = new QwpEgressColumnDef();
            def.of((String) nameTypePairs[i], ((Number) nameTypePairs[i + 1]).intValue(), version);
            cols.add(def);
        }
        return cols;
    }

    /**
     * The table block of a batch of rows {@code [lo, hi)}, built fresh.
     */
    private static byte[] emit(ObjList<QwpEgressColumnDef> cols, RowSource rows, int lo, int hi, boolean isFirstBatch) {
        try (
                QwpResultBatchBuffer batch = new QwpResultBatchBuffer();
                QwpEgressConnSymbolDict dict = new QwpEgressConnSymbolDict()
        ) {
            batch.beginBatch(cols, null, dict, false);
            appendRows(batch, rows, lo, hi);
            return emitPrefix(batch, hi - lo, isFirstBatch);
        }
    }

    private static byte[] emitPrefix(QwpResultBatchBuffer batch, int rowCount, boolean isFirstBatch) {
        int size = batch.computeTableBlockSize(rowCount, isFirstBatch);
        long buf = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            int written = batch.emitTableBlockPrefix(buf, buf + size, rowCount, isFirstBatch);
            Assert.assertEquals("the emit writes the size computed for it", size, written);
            // one byte less does not fit
            Assert.assertEquals(-1, batch.emitTableBlockPrefix(buf, buf + size - 1, rowCount, isFirstBatch));
            byte[] bytes = new byte[written];
            for (int i = 0; i < written; i++) {
                bytes[i] = Unsafe.getByte(buf + i);
            }
            return bytes;
        } finally {
            Unsafe.free(buf, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * The rows of the schema tests: STRING and VARCHAR columns read
     * {@link #STRINGS}; DECIMAL(10, 2) 123.45, NULL, -0.01; DECIMAL(2, 1)
     * 1.5, NULL, -9.9; the arrays NULL; LONG 1, 2, 3.
     */
    private static RowSource schemaRows() {
        return new RowSource(
                STRINGS,
                new long[]{12_345, Decimals.DECIMAL64_NULL, -1},
                new byte[]{15, Decimals.DECIMAL8_NULL, -99}
        );
    }

    private static class RowSource implements Record {
        private final byte[] decimal8s;
        private final long[] decimals;
        private final String[] strings;
        int row;

        RowSource(String[] strings, long[] decimals, byte[] decimal8s) {
            this.strings = strings;
            this.decimals = decimals;
            this.decimal8s = decimal8s;
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            return null;
        }

        @Override
        public long getDecimal64(int col) {
            return decimals[row];
        }

        @Override
        public byte getDecimal8(int col) {
            return decimal8s[row];
        }

        @Override
        public long getLong(int col) {
            return row + 1;
        }

        @Override
        public CharSequence getStrA(int col) {
            return strings[row];
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            String value = strings[row];
            return value == null ? null : new Utf8String(value);
        }
    }

    /**
     * Writes the expected table block bytes, little-endian.
     */
    private static class WireWriter {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        /**
         * A column descriptor up to its type code, without a type detail.
         */
        WireWriter columnDef(String name, byte wireType) {
            byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
            varint(bytes.length);
            out.writeBytes(bytes);
            return u8(wireType);
        }

        WireWriter i64(long value) {
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array());
            return this;
        }

        /**
         * The data of the schema tests' columns, which row 1 has NULL but in
         * LONG, and the arrays in every row.
         */
        void schemaColumnData() {
            // s and v: null flag, bitmap, offsets, then the bytes of "" and "héllo"
            for (int i = 0; i < 2; i++) {
                u8(1).u8(0b010);
                u32(0).u32(0).u32(6);
                out.writeBytes("h\u00e9llo".getBytes(StandardCharsets.UTF_8));
            }
            // d: null flag, bitmap, scale, values
            u8(1).u8(0b010).u8(2).i64(12_345).i64(-1);
            // e: DECIMAL8 widened to DECIMAL64
            u8(1).u8(0b010).u8(1).i64(15).i64(-99);
            // a and w: every row NULL, no values
            u8(1).u8(0b111);
            u8(1).u8(0b111);
            // l: no NULLs
            u8(0).i64(1).i64(2).i64(3);
        }

        /**
         * The empty table name, then the row count.
         */
        void tableHeader(int rowCount) {
            varint(0);
            varint(rowCount);
        }

        byte[] toByteArray() {
            return out.toByteArray();
        }

        WireWriter u32(int value) {
            out.writeBytes(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(value).array());
            return this;
        }

        WireWriter u8(int value) {
            out.write(value);
            return this;
        }

        void varint(long value) {
            while ((value & ~0x7FL) != 0) {
                out.write((int) ((value & 0x7F) | 0x80));
                value >>>= 7;
            }
            out.write((int) value);
        }
    }
}
