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

import io.questdb.cairo.sql.Record;
import io.questdb.cutlass.qwp.codec.QwpEgressColumnDef;
import io.questdb.cutlass.qwp.codec.QwpEgressConnSymbolDict;
import io.questdb.cutlass.qwp.codec.QwpResultBatchBuffer;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.junit.Assert;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

/**
 * Builds and checks the table blocks of QWP query results below the
 * connection, for the unit tests of {@link QwpResultBatchBuffer}: the column
 * definitions of a connection, a batch of rows emitted whole or in slices, and
 * the expected bytes, written out by hand with {@link WireWriter}.
 */
final class QwpTableBlockTestFixtures {

    private QwpTableBlockTestFixtures() {
    }

    /**
     * Appends rows {@code [lo, hi)} of {@code rows} to {@code batch}.
     */
    static void appendRows(QwpResultBatchBuffer batch, RowSource rows, int lo, int hi) {
        for (int r = lo; r < hi; r++) {
            rows.row = r;
            batch.appendRow(rows);
        }
    }

    /**
     * Splits a batch of {@code rowCount} rows at every row, as the server splits
     * a batch that does not fit its send buffer, and asserts that each slice
     * goes out as a batch of its own rows does: the first one with the schema,
     * the rest without.
     */
    static void assertSlicesMatchBatchesOfTheirRows(ObjList<QwpEgressColumnDef> cols, RowSource rows, int rowCount) {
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
    }

    /**
     * Column definitions of a connection that negotiated {@code version}, from
     * name and QuestDB type pairs.
     */
    static ObjList<QwpEgressColumnDef> defs(byte version, Object... nameTypePairs) {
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
    static byte[] emit(ObjList<QwpEgressColumnDef> cols, RowSource rows, int lo, int hi, boolean isFirstBatch) {
        try (
                QwpResultBatchBuffer batch = new QwpResultBatchBuffer();
                QwpEgressConnSymbolDict dict = new QwpEgressConnSymbolDict()
        ) {
            batch.beginBatch(cols, null, dict, false);
            appendRows(batch, rows, lo, hi);
            return emitPrefix(batch, hi - lo, isFirstBatch);
        }
    }

    /**
     * The table block of the first {@code rowCount} rows {@code batch} holds.
     * The emit must write exactly the size the batch computes for it, and must
     * not fit one byte less.
     */
    static byte[] emitPrefix(QwpResultBatchBuffer batch, int rowCount, boolean isFirstBatch) {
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
     * The rows of a test, read as a {@link Record}: {@link #appendRows} sets
     * {@link #row} to the row the batch reads next.
     */
    abstract static class RowSource implements Record {
        int row;
    }

    /**
     * Writes the expected table block bytes, little-endian.
     */
    static final class WireWriter {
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
         * The column count and one descriptor per column, which the first batch
         * of a query carries, for columns without a type detail.
         */
        WireWriter schema(String[] names, byte[] wireTypes) {
            varint(names.length);
            for (int i = 0; i < names.length; i++) {
                columnDef(names[i], wireTypes[i]);
            }
            return this;
        }

        /**
         * The empty table name, then the row count.
         */
        WireWriter tableHeader(int rowCount) {
            varint(0);
            return varint(rowCount);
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

        /**
         * The UTF-8 bytes of {@code value}, without a length.
         */
        WireWriter utf8(String value) {
            out.writeBytes(value.getBytes(StandardCharsets.UTF_8));
            return this;
        }

        WireWriter varint(long value) {
            while ((value & ~0x7FL) != 0) {
                out.write((int) ((value & 0x7F) | 0x80));
                value >>>= 7;
            }
            out.write((int) value);
            return this;
        }
    }
}
