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

package io.questdb.griffin.batch.kernel;

import io.questdb.std.Unsafe;

import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;

/**
 * Binds the Rust batch protocol encoder in {@code qdbr/src/kernel/encode/ffi.rs}.
 * <p>
 * {@link #encodeBatch} formats rows from a described batch directly into a caller-supplied
 * wire buffer for PGWire (text/binary), CSV export, or HTTP JSON, stopping cleanly on complete
 * row boundaries when the buffer fills.
 */
public final class NativeEncode {
    /**
     * Flag bit in {@code EncodeColSpec.flags} selecting PGWire binary encoding for a column.
     */
    public static final int COL_FLAG_PG_BINARY = 1;
    /**
     * Byte offset of {@code col_index} within {@code EncodeColSpec}.
     */
    public static final int COL_SPEC_COL_INDEX_OFFSET = 0;
    /**
     * Byte offset of {@code flags} within {@code EncodeColSpec}.
     */
    public static final int COL_SPEC_FLAGS_OFFSET = 4;
    /**
     * Byte size of one {@code EncodeColSpec}.
     */
    public static final int COL_SPEC_SIZE = 8;

    /**
     * Flag bit for JSON encoding: emit a leading comma before the first encoded row.
     */
    public static final int FLAG_HAS_PRECEDING_ROW = 2;
    /**
     * Flag bit for JSON encoding: quote LONG values as JSON strings ({@code quoteLargeNum}).
     */
    public static final int FLAG_QUOTE_LARGE_NUM = 1;

    /**
     * Format code for CSV export ({@code Format::Csv}).
     */
    public static final int FORMAT_CSV = 1;
    /**
     * Format code for HTTP JSON dataset rows ({@code Format::Json}).
     */
    public static final int FORMAT_JSON = 2;
    /**
     * Format code for PGWire DataRow messages ({@code Format::Pg}).
     */
    public static final int FORMAT_PG = 0;

    /**
     * Byte offset of {@code bytes_written} within {@code EncodeResultDesc}.
     */
    public static final int RESULT_BYTES_WRITTEN_OFFSET = 8;
    /**
     * Byte size of {@code EncodeResultDesc}.
     */
    public static final int RESULT_DESC_SIZE = 16;
    /**
     * Byte offset of {@code rows_written} within {@code EncodeResultDesc}.
     */
    public static final int RESULT_ROWS_WRITTEN_OFFSET = 0;
    /**
     * Byte offset of {@code status} within {@code EncodeResultDesc}.
     */
    public static final int RESULT_STATUS_OFFSET = 4;

    /**
     * Output buffer filled before finishing all requested rows.
     */
    public static final int STATUS_BUFFER_FULL = 1;
    /**
     * Batch requires row-by-row Java fallback (unsupported type/layout, row error, or huge PG row).
     */
    public static final int STATUS_FALLBACK = 2;
    /**
     * All requested rows encoded cleanly into the output buffer.
     */
    public static final int STATUS_OK = 0;

    private static final MethodHandle ENCODE_BATCH = NativeCalls.bind(
            "qdb_encode_batch",
            ValueLayout.JAVA_LONG,
            ValueLayout.JAVA_LONG, // columns
            ValueLayout.JAVA_INT,  // column_count
            ValueLayout.JAVA_LONG, // col_specs
            ValueLayout.JAVA_INT,  // spec_count
            ValueLayout.JAVA_INT,  // format
            ValueLayout.JAVA_INT,  // flags
            ValueLayout.JAVA_INT,  // start_row
            ValueLayout.JAVA_INT,  // max_rows
            ValueLayout.JAVA_LONG, // out_buf
            ValueLayout.JAVA_LONG, // out_cap
            ValueLayout.JAVA_LONG  // out_result
    );

    private static final MethodHandle ENCODE_BATCH_INDEXED = NativeCalls.bind(
            "qdb_encode_batch_indexed",
            ValueLayout.JAVA_LONG,
            ValueLayout.JAVA_LONG, // columns
            ValueLayout.JAVA_INT,  // column_count
            ValueLayout.JAVA_LONG, // col_specs
            ValueLayout.JAVA_INT,  // spec_count
            ValueLayout.JAVA_INT,  // format
            ValueLayout.JAVA_INT,  // flags
            ValueLayout.JAVA_INT,  // start_row
            ValueLayout.JAVA_INT,  // max_rows
            ValueLayout.JAVA_LONG, // out_buf
            ValueLayout.JAVA_LONG, // out_cap
            ValueLayout.JAVA_LONG, // out_row_ends
            ValueLayout.JAVA_INT,  // row_ends_base
            ValueLayout.JAVA_LONG  // out_result
    );

    private NativeEncode() {
    }

    /**
     * Packs a single-byte ASCII CSV delimiter into the {@code flags} word.
     */
    public static int csvFlags(char delimiter) {
        return (delimiter & 0xFF) << 8;
    }

    /**
     * Encodes up to {@code maxRows} starting at {@code startRow} into {@code [outBuf, outBuf + outCap)}.
     * Writes rows written, status, and bytes written into {@code outResult}.
     */
    public static void encodeBatch(
            long columns,
            int columnCount,
            long colSpecs,
            int specCount,
            int format,
            int flags,
            int startRow,
            int maxRows,
            long outBuf,
            long outCap,
            long outResult
    ) {
        try {
            NativeCalls.check((long) ENCODE_BATCH.invokeExact(
                    columns,
                    columnCount,
                    colSpecs,
                    specCount,
                    format,
                    flags,
                    startRow,
                    maxRows,
                    outBuf,
                    outCap,
                    outResult
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Encodes up to {@code maxRows} starting at {@code startRow} into {@code [outBuf, outBuf + outCap)}
     * and records each completed row's cumulative byte end offset ({@code rowEndsBase + pos}) into
     * {@code outRowEnds[0..rowsWritten)}.
     */
    public static void encodeBatchIndexed(
            long columns,
            int columnCount,
            long colSpecs,
            int specCount,
            int format,
            int flags,
            int startRow,
            int maxRows,
            long outBuf,
            long outCap,
            long outRowEnds,
            int rowEndsBase,
            long outResult
    ) {
        try {
            NativeCalls.check((long) ENCODE_BATCH_INDEXED.invokeExact(
                    columns,
                    columnCount,
                    colSpecs,
                    specCount,
                    format,
                    flags,
                    startRow,
                    maxRows,
                    outBuf,
                    outCap,
                    outRowEnds,
                    rowEndsBase,
                    outResult
            ));
        } catch (Throwable th) {
            throw NativeCalls.rethrow(th);
        }
    }

    /**
     * Packs HTTP JSON encoding flags.
     */
    public static int jsonFlags(boolean isQuoteLargeNum, boolean hasPrecedingRow) {
        return (isQuoteLargeNum ? FLAG_QUOTE_LARGE_NUM : 0) | (hasPrecedingRow ? FLAG_HAS_PRECEDING_ROW : 0);
    }

    /**
     * Writes one 8-byte {@code EncodeColSpec} at {@code address}.
     */
    public static void putColSpec(long address, int colIndex, int flags) {
        Unsafe.putInt(address + COL_SPEC_COL_INDEX_OFFSET, colIndex);
        Unsafe.putInt(address + COL_SPEC_FLAGS_OFFSET, flags);
    }

    /**
     * Reads {@code bytes_written} from an {@code EncodeResultDesc}.
     */
    public static long resultBytesWritten(long resultAddress) {
        return Unsafe.getLong(resultAddress + RESULT_BYTES_WRITTEN_OFFSET);
    }

    /**
     * Reads {@code rows_written} from an {@code EncodeResultDesc}.
     */
    public static int resultRowsWritten(long resultAddress) {
        return Unsafe.getInt(resultAddress + RESULT_ROWS_WRITTEN_OFFSET);
    }

    /**
     * Reads {@code status} from an {@code EncodeResultDesc}.
     */
    public static int resultStatus(long resultAddress) {
        return Unsafe.getInt(resultAddress + RESULT_STATUS_OFFSET);
    }
}
