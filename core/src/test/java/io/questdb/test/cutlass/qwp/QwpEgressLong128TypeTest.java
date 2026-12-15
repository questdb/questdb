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
import io.questdb.cutlass.qwp.codec.QwpColumnTypeMapper;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.RowSource;
import io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.WireWriter;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.assertSlicesMatchBatchesOfTheirRows;
import static io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.defs;
import static io.questdb.test.cutlass.qwp.QwpTableBlockTestFixtures.emit;

/**
 * The LONG128 result column type of QWP version 3, below the connection: the
 * versions that map a LONG128 column to it, and the bytes
 * {@link QwpResultBatchBuffer} writes for it, the low and then the high half
 * of each value, as for a UUID. The expected bytes follow the wire layout of
 * {@link QwpConstants#TYPE_LONG128}, written out by hand here;
 * {@code QwpEgressTypesExhaustiveTest} reads the same columns through the Java
 * client.
 */
public class QwpEgressLong128TypeTest {

    @Test
    public void testColumnDefHasNoTypeDetail() {
        QwpEgressColumnDef def = new QwpEgressColumnDef();
        def.of("l", ColumnType.LONG128, QwpConstants.VERSION_3);
        Assert.assertEquals(QwpConstants.TYPE_LONG128, def.getWireType());
        Assert.assertEquals(ColumnType.LONG128, def.getQuestdbColumnType());
        // the descriptor ends at the type code
        Assert.assertEquals(QwpEgressColumnDef.NO_TYPE_DETAIL, def.getTypeDetail());
        Assert.assertEquals(0, def.getScale());
        Assert.assertEquals(0, def.getPrecisionBits());
        Assert.assertEquals(0, def.getIntervalUnit());
        // the two-argument form is version 1
        try {
            def.of("l", ColumnType.LONG128);
            Assert.fail("LONG128 has no wire type at version 1");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type LONG128", e.getMessage());
        }
    }

    @Test
    public void testLong128ColumnWireLayout() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // rows 1 and 3 are NULL; row 2 holds LONG_NULL in one half only, which
            // makes it a value
            long[][] values = {{1, 2}, null, {Numbers.LONG_NULL, 7}, null, {-1, Long.MAX_VALUE}};
            ObjList<QwpEgressColumnDef> cols = defs(QwpConstants.VERSION_3, "l", ColumnType.LONG128);
            byte[] actual = emit(cols, rows(values), 0, values.length, true);

            WireWriter expected = new WireWriter();
            expected.tableHeader(values.length);
            expected.schema(new String[]{"l"}, new byte[]{QwpConstants.TYPE_LONG128});
            expected.u8(1).u8(0b01010); // null flag, then the bitmap of rows 1 and 3
            // the low half, then the high half, of each non-null value
            expected.i64(1).i64(2);
            expected.i64(Numbers.LONG_NULL).i64(7);
            expected.i64(-1).i64(Long.MAX_VALUE);
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // without NULLs the column has no bitmap
            long[][] noNulls = {{3, 4}, {0, Numbers.LONG_NULL}};
            actual = emit(cols, rows(noNulls), 0, noNulls.length, false);
            expected = new WireWriter();
            expected.tableHeader(noNulls.length);
            expected.u8(0).i64(3).i64(4).i64(0).i64(Numbers.LONG_NULL);
            Assert.assertArrayEquals(expected.toByteArray(), actual);

            // a UUID column of the same values differs in its type code alone
            ObjList<QwpEgressColumnDef> uuidCols = defs(QwpConstants.VERSION_3, "l", ColumnType.UUID);
            Assert.assertArrayEquals(
                    emit(cols, rows(values), 0, values.length, false),
                    emit(uuidCols, rows(values), 0, values.length, false)
            );
        });
    }

    @Test
    public void testLong128HasWireTypeFromVersion3() {
        // no connection runs at version 2, the one below version 3
        for (byte version : new byte[]{QwpConstants.VERSION, QwpConstants.VERSION_2_RETIRED}) {
            assertUnsupported(version);
        }
        Assert.assertEquals(
                QwpConstants.TYPE_LONG128,
                QwpColumnTypeMapper.toWireType(ColumnType.LONG128, QwpConstants.VERSION_3)
        );
        // the one-argument form maps as version 1
        try {
            QwpColumnTypeMapper.toWireType(ColumnType.LONG128);
            Assert.fail("LONG128 has no wire type at version 1");
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type LONG128", e.getMessage());
        }
    }

    @Test
    public void testSlicesMatchBatchesOfTheirRows() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // NULLs make each slice start at a different value
            final int rowCount = 37;
            long[][] values = new long[rowCount][];
            for (int r = 0; r < rowCount; r++) {
                values[r] = r % 3 == 1 ? null : new long[]{r * 1_000L, -r};
            }
            ObjList<QwpEgressColumnDef> cols = defs(
                    QwpConstants.VERSION_3,
                    "l", ColumnType.LONG128,
                    "u", ColumnType.UUID
            );
            assertSlicesMatchBatchesOfTheirRows(cols, rows(values), rowCount);
        });
    }

    private static void assertUnsupported(byte version) {
        try {
            QwpColumnTypeMapper.toWireType(ColumnType.LONG128, version);
            Assert.fail("expected no wire type for LONG128 at version " + version);
        } catch (UnsupportedOperationException e) {
            Assert.assertEquals("QWP egress: unsupported column type LONG128", e.getMessage());
        }
    }

    /**
     * Rows whose 128-bit columns read {@code values}, the low and the high half
     * of each; a null entry is NULL, both halves {@code LONG_NULL}.
     */
    private static Long128Rows rows(long[][] values) {
        return new Long128Rows(values);
    }

    private static class Long128Rows extends RowSource {
        private final long[][] values;

        Long128Rows(long[][] values) {
            this.values = values;
        }

        @Override
        public long getLong128Hi(int col) {
            long[] value = values[row];
            return value == null ? Numbers.LONG_NULL : value[1];
        }

        @Override
        public long getLong128Lo(int col) {
            long[] value = values[row];
            return value == null ? Numbers.LONG_NULL : value[0];
        }
    }
}
