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
import io.questdb.cairo.sql.Record;
import io.questdb.cutlass.qwp.codec.QwpColumnTypeMapper;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressConnSymbolDict;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.std.Interval;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8String;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * The INTERVAL and NULL result column types of QWP version 3, below the
 * connection: which QuestDB types map to them at which version, which version
 * the upgrade carriers ask for and which one the connection then runs at, and
 * the bytes {@link QwpResultBatchBuffer} writes for them. The expected bytes
 * follow the wire layout of {@link QwpConstants#TYPE_INTERVAL} and
 * {@link QwpConstants#TYPE_NULL}, written out by hand here;
 * {@code QwpEgressTypesExhaustiveTest} reads the same columns through the Java
 * client.
 */
public class QwpEgressIntervalAndNullTypesTest {

    @Test
    public void testClientMaxVersionCarriers() {
        Assert.assertEquals("neither carrier", 1, QwpEgressUpgradeProcessor.parseClientMaxVersion(null, null));
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("3"), null));
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.parseClientMaxVersion(null, utf8("3")));
        // as the clients of QuestDB 9.4.0 to 9.4.2 ask; negotiateVersion() decides what they get
        Assert.assertEquals(2, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("2"), null));
        Assert.assertEquals(2, QwpEgressUpgradeProcessor.parseClientMaxVersion(null, utf8("2")));
        // the connection caps it at the endpoint's own maximum
        Assert.assertEquals(99, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("99"), null));
        // the URL parameter wins over the header, either way
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("3"), utf8("1")));
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("1"), utf8("3")));
        // no version from 1 up is version 1
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("0"), null));
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("-2"), null));
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8(""), null));
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("two"), null));
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("99999999999"), null));
        // a malformed URL parameter still wins: it is the browser's own
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.parseClientMaxVersion(utf8("3"), utf8("x")));
    }

    @Test
    public void testColumnDefRecordsIntervalUnit() {
        QwpEgressColumnDef def = new QwpEgressColumnDef();
        def.of("i", ColumnType.INTERVAL_TIMESTAMP_NANO, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpConstants.TYPE_INTERVAL, def.getWireType());
        Assert.assertEquals(QwpConstants.INTERVAL_UNIT_NANOS, def.getIntervalUnit());
        def.of("i", ColumnType.INTERVAL_RAW, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpConstants.INTERVAL_UNIT_RAW, def.getIntervalUnit());
        def.of("i", ColumnType.INTERVAL_TIMESTAMP_MICRO, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpConstants.INTERVAL_UNIT_MICROS, def.getIntervalUnit());
        // a reused definition forgets the unit
        def.of("n", ColumnType.NULL, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpConstants.TYPE_NULL, def.getWireType());
        Assert.assertEquals(0, def.getIntervalUnit());
        // the two-argument form is version 1
        def.of("l", ColumnType.LONG);
        Assert.assertEquals(QwpConstants.TYPE_LONG, def.getWireType());
        try {
            def.of("n", ColumnType.NULL);
            Assert.fail("NULL has no wire type at version 1");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type NULL", e.getMessage());
        }
    }

    @Test
    public void testIntervalAndNullHaveWireTypesFromVersion3() {
        final int[] intervalTypes = {
                ColumnType.INTERVAL_TIMESTAMP_MICRO,
                ColumnType.INTERVAL_TIMESTAMP_NANO,
                ColumnType.INTERVAL_RAW
        };
        // no connection runs at version 2, the one below version 3
        for (byte version : new byte[]{QwpConstants.VERSION, QwpConstants.VERSION_2_RETIRED}) {
            for (int type : intervalTypes) {
                assertUnsupported(type, version, "QWP egress: unsupported column type INTERVAL");
            }
            assertUnsupported(ColumnType.NULL, version, "QWP egress: unsupported column type NULL");
        }
        for (int type : intervalTypes) {
            Assert.assertEquals(QwpConstants.TYPE_INTERVAL, QwpColumnTypeMapper.toWireType(type, QwpConstants.VERSION_3));
        }
        Assert.assertEquals(QwpConstants.TYPE_NULL, QwpColumnTypeMapper.toWireType(ColumnType.NULL, QwpConstants.VERSION_3));

        // the one-argument form maps as version 1
        Assert.assertEquals(QwpConstants.TYPE_LONG, QwpColumnTypeMapper.toWireType(ColumnType.LONG));
        try {
            QwpColumnTypeMapper.toWireType(ColumnType.INTERVAL_TIMESTAMP_MICRO);
            Assert.fail("INTERVAL has no wire type at version 1");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type INTERVAL", e.getMessage());
        }
        // version 3 leaves the other types as they were, supported or not; it
        // gives STRING a wire type too, see QwpEgressTypeDetailsTest
        Assert.assertEquals(QwpConstants.TYPE_LONG, QwpColumnTypeMapper.toWireType(ColumnType.LONG, QwpConstants.VERSION_3));
        Assert.assertEquals(QwpConstants.TYPE_VARCHAR, QwpColumnTypeMapper.toWireType(ColumnType.VARCHAR, QwpConstants.VERSION_3));
        assertUnsupported(ColumnType.RECORD, QwpConstants.VERSION_3, "QWP egress: unsupported column type RECORD");
    }

    @Test
    public void testIntervalColumnWireLayout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // rows 1 and 3 are NULL intervals
            long[][] intervals = {{-5, 5}, null, {Long.MIN_VALUE + 1, Long.MAX_VALUE}, null, {7, 7}};
            ObjList<QwpEgressColumnDef> cols = defs("i", ColumnType.INTERVAL_TIMESTAMP_MICRO);
            byte[] actual = emit(cols, rows(intervals, null), 0, intervals.length, true);

            WireWriter expected = new WireWriter();
            expected.tableHeader(intervals.length);
            expected.schema(new String[]{"i"}, new byte[]{QwpConstants.TYPE_INTERVAL});
            expected.u8(1).u8(0b01010); // null flag, then the bitmap of rows 1 and 3
            expected.u8(QwpConstants.INTERVAL_UNIT_MICROS);
            expected.i64(-5).i64(5);
            expected.i64(Long.MIN_VALUE + 1).i64(Long.MAX_VALUE);
            expected.i64(7).i64(7);
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // without NULLs the column has no bitmap
            long[][] noNulls = {{1, 2}};
            cols = defs("i", ColumnType.INTERVAL_TIMESTAMP_NANO);
            actual = emit(cols, rows(noNulls, null), 0, 1, false);
            expected = new WireWriter();
            expected.tableHeader(1);
            expected.u8(0).u8(QwpConstants.INTERVAL_UNIT_NANOS).i64(1).i64(2);
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // an empty batch still names the unit
            cols = defs("i", ColumnType.INTERVAL_RAW);
            actual = emit(cols, rows(new long[0][], null), 0, 0, false);
            expected = new WireWriter();
            expected.tableHeader(0);
            expected.u8(0).u8(QwpConstants.INTERVAL_UNIT_RAW);
            Assert.assertArrayEquals(expected.toByteArray(), actual);
        });
    }

    @Test
    public void testNegotiatedVersion() {
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.negotiateVersion(1));
        // QuestDB 9.4.0 to 9.4.2 negotiate version 2 for an earlier wire format,
        // which their clients ask for: they get version 1, as before version 3
        Assert.assertEquals(1, QwpEgressUpgradeProcessor.negotiateVersion(2));
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.negotiateVersion(3));
        // the endpoint caps the client's version at its own maximum
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.negotiateVersion(4));
        Assert.assertEquals(3, QwpEgressUpgradeProcessor.negotiateVersion(Integer.MAX_VALUE));
    }

    @Test
    public void testNullColumnHasNoData() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // LONG, NULL, LONG, NULL: the NULL columns add nothing past the schema
            long[] longs = {11, Numbers.LONG_NULL, 13};
            ObjList<QwpEgressColumnDef> cols = defs(
                    "a", ColumnType.LONG,
                    "n", ColumnType.NULL,
                    "b", ColumnType.LONG,
                    "m", ColumnType.NULL
            );
            byte[] actual = emit(cols, rows(null, longs), 0, longs.length, true);

            WireWriter expected = new WireWriter();
            expected.tableHeader(longs.length);
            expected.schema(
                    new String[]{"a", "n", "b", "m"},
                    new byte[]{QwpConstants.TYPE_LONG, QwpConstants.TYPE_NULL, QwpConstants.TYPE_LONG, QwpConstants.TYPE_NULL}
            );
            // a: null flag, the bitmap of row 1, the two values
            expected.u8(1).u8(0b010).i64(11).i64(13);
            // b: the same column again
            expected.u8(1).u8(0b010).i64(11).i64(13);
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // a result of nothing but NULL columns carries its row count alone
            cols = defs("n", ColumnType.NULL);
            actual = emit(cols, rows(null, longs), 0, longs.length, false);
            expected = new WireWriter();
            expected.tableHeader(longs.length);
            Assert.assertArrayEquals(expected.toByteArray(), actual);
        });
    }

    @Test
    public void testSlicesMatchBatchesOfTheirRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // The server splits a batch that does not fit its send buffer, and
            // ships each slice as a batch of its own rows. NULLs in the
            // INTERVAL column make each slice start at a different value.
            final int rowCount = 37;
            long[][] intervals = new long[rowCount][];
            long[] longs = new long[rowCount];
            for (int r = 0; r < rowCount; r++) {
                intervals[r] = r % 3 == 1 ? null : new long[]{r * 1_000L, r * 1_000L + 999};
                longs[r] = r % 5 == 2 ? Numbers.LONG_NULL : r;
            }
            ObjList<QwpEgressColumnDef> cols = defs(
                    "i", ColumnType.INTERVAL_TIMESTAMP_MICRO,
                    "n", ColumnType.NULL,
                    "l", ColumnType.LONG
            );
            for (int split = 0; split <= rowCount; split++) {
                try (
                        QwpResultBatchBuffer batch = new QwpResultBatchBuffer();
                        QwpEgressConnSymbolDict dict = new QwpEgressConnSymbolDict()
                ) {
                    batch.beginBatch(cols, null, dict, false);
                    appendRows(batch, rows(intervals, longs), 0, rowCount);

                    byte[] head = emitPrefix(batch, split, true);
                    Assert.assertArrayEquals(
                            "first " + split + " rows",
                            emit(cols, rows(intervals, longs), 0, split, true),
                            head
                    );
                    batch.advanceStartRow(split);
                    byte[] tail = emitPrefix(batch, rowCount - split, false);
                    Assert.assertArrayEquals(
                            "rows from " + split,
                            emit(cols, rows(intervals, longs), split, rowCount, false),
                            tail
                    );
                }
            }
        });
    }

    @Test
    public void testUnknownIntervalTypeHasNoUnit() {
        // an INTERVAL whose bounds have a unit QWP cannot name
        final int futureIntervalType = ColumnType.INTERVAL | 1 << 19;
        try {
            QwpColumnTypeMapper.toIntervalUnit(futureIntervalType);
            Assert.fail("no unit for an unknown interval type");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type unknown", e.getMessage());
        }
    }

    private static void appendRows(QwpResultBatchBuffer batch, RowSource rows, int lo, int hi) {
        for (int r = lo; r < hi; r++) {
            rows.row = r;
            batch.appendRow(rows);
        }
    }

    private static void assertUnsupported(int columnType, byte version, String message) {
        try {
            QwpColumnTypeMapper.toWireType(columnType, version);
            Assert.fail("expected no wire type for " + ColumnType.nameOf(columnType) + " at version " + version);
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals(message, e.getMessage());
        }
    }

    /**
     * Column definitions of a version 3 connection, from name and QuestDB type pairs.
     */
    private static ObjList<QwpEgressColumnDef> defs(Object... nameTypePairs) {
        ObjList<QwpEgressColumnDef> cols = new ObjList<>();
        for (int i = 0; i < nameTypePairs.length; i += 2) {
            QwpEgressColumnDef def = new QwpEgressColumnDef();
            def.of((String) nameTypePairs[i], ((Number) nameTypePairs[i + 1]).intValue(), QwpConstants.VERSION_3);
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
     * Rows whose INTERVAL columns read {@code intervals} (a null entry is a NULL
     * interval) and whose LONG columns read {@code longs}.
     */
    private static RowSource rows(long[][] intervals, long[] longs) {
        return new RowSource(intervals, longs);
    }

    private static Utf8String utf8(String value) {
        return new Utf8String(value);
    }

    private static class RowSource implements Record {
        private final Interval interval = new Interval();
        private final long[][] intervals;
        private final long[] longs;
        int row;

        RowSource(long[][] intervals, long[] longs) {
            this.intervals = intervals;
            this.longs = longs;
        }

        @Override
        public Interval getInterval(int col) {
            long[] bounds = intervals[row];
            return bounds == null ? Interval.NULL : interval.of(bounds[0], bounds[1]);
        }

        @Override
        public long getLong(int col) {
            return longs[row];
        }
    }

    /**
     * Writes the expected table block bytes, little-endian.
     */
    private static class WireWriter {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        WireWriter i64(long value) {
            out.writeBytes(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array());
            return this;
        }

        /**
         * The column count and one name and type code per column, which the first
         * batch of a query carries.
         */
        void schema(String[] names, byte[] wireTypes) {
            varint(names.length);
            for (int i = 0; i < names.length; i++) {
                byte[] name = names[i].getBytes(StandardCharsets.UTF_8);
                varint(name.length);
                out.writeBytes(name);
                u8(wireTypes[i]);
            }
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

        WireWriter u8(int value) {
            out.write(value);
            return this;
        }

        private void varint(long value) {
            while ((value & ~0x7FL) != 0) {
                out.write((int) ((value & 0x7F) | 0x80));
                value >>>= 7;
            }
            out.write((int) value);
        }
    }
}
