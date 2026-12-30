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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeEncode;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Reusable native batch protocol encoder for {@link ResultBatch} consumers (PGWire, CSV export,
 * and HTTP JSON).
 * <p>
 * Caches the off-heap {@code ColumnDesc} array, {@code EncodeColSpec} array, and symbol
 * dictionary descriptions across socket-buffer flushes within the same batch so resuming after
 * {@link NativeEncode#STATUS_BUFFER_FULL} avoids re-describing columns.
 */
public final class BatchProtocolEncoder implements QuietCloseable {
    private final ProtocolEncoderScratch scratch = new ProtocolEncoderScratch();
    private long describedBatchSeq = -1;
    private int describedColumnCount;
    private @Nullable ResultBatch describedResult;
    private boolean isBatchFallback;
    private long lastBytesWritten;
    private int lastRowsWritten;

    /**
     * Checks whether the Rust batch encoder supports {@code columnType} for the target protocol.
     */
    public static boolean isSupportedType(int columnType, boolean isPg) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN,
                 ColumnType.BYTE,
                 ColumnType.SHORT,
                 ColumnType.CHAR,
                 ColumnType.INT,
                 ColumnType.LONG,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP,
                 ColumnType.FLOAT,
                 ColumnType.DOUBLE,
                 ColumnType.STRING,
                 ColumnType.VARCHAR,
                 ColumnType.SYMBOL,
                 ColumnType.LONG256,
                 ColumnType.UUID,
                 ColumnType.IPv4,
                 ColumnType.GEOBYTE,
                 ColumnType.GEOSHORT,
                 ColumnType.GEOINT,
                 ColumnType.GEOLONG,
                 ColumnType.DECIMAL8,
                 ColumnType.DECIMAL16,
                 ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256,
                 ColumnType.NULL -> true;
            case ColumnType.ARRAY_STRING -> isPg;
            case ColumnType.BINARY, ColumnType.RECORD -> !isPg;
            default -> false;
        };
    }

    @Override
    public void close() {
        describedResult = null;
        describedBatchSeq = -1;
        describedColumnCount = 0;
        isBatchFallback = false;
        lastRowsWritten = 0;
        lastBytesWritten = 0;
        scratch.close();
    }

    /**
     * Encodes up to {@code maxRows} from {@code resultBatch} as CSV rows into {@code [outBuf, outBuf + outCap)}.
     */
    public int encodeCsv(
            ResultBatch resultBatch,
            RecordMetadata metadata,
            char delimiter,
            int maxRows,
            long outBuf,
            long outCap
    ) {
        if (!resultBatch.canReadByColumn() || delimiter == 0 || delimiter >= 0x80) {
            return fallback();
        }
        if (maxRows <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_OK;
        }
        if (outCap <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_BUFFER_FULL;
        }
        final int columnCount = metadata.getColumnCount();
        if (isNewBatch(resultBatch)) {
            if (!describeAndConfigureIdentitySpecs(resultBatch, metadata, columnCount, false, 0, null)) {
                return fallback();
            }
        } else if (isBatchFallback) {
            return fallback();
        }
        return invoke(
                columnCount,
                NativeEncode.FORMAT_CSV,
                NativeEncode.csvFlags(delimiter),
                resultBatch.currentRowIndex(),
                maxRows,
                outBuf,
                outCap
        );
    }

    /**
     * Encodes up to {@code maxRows} from {@code resultBatch} as HTTP JSON dataset rows into {@code [outBuf, outBuf + outCap)}.
     */
    public int encodeJson(
            ResultBatch resultBatch,
            RecordMetadata metadata,
            IntList columnSkewList,
            int columnCount,
            boolean isQuoteLargeNum,
            boolean hasPrecedingRow,
            int maxRows,
            long outBuf,
            long outCap
    ) {
        if (!resultBatch.canReadByColumn()) {
            return fallback();
        }
        if (maxRows <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_OK;
        }
        if (outCap <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_BUFFER_FULL;
        }
        if (isNewBatch(resultBatch)) {
            if (!describeAndConfigureJsonSpecs(resultBatch, metadata, columnSkewList, columnCount)) {
                return fallback();
            }
        } else if (isBatchFallback) {
            return fallback();
        }
        return invoke(
                columnCount,
                NativeEncode.FORMAT_JSON,
                NativeEncode.jsonFlags(isQuoteLargeNum, hasPrecedingRow),
                resultBatch.currentRowIndex(),
                maxRows,
                outBuf,
                outCap
        );
    }

    /**
     * Encodes up to {@code maxRows} from {@code resultBatch} as PGWire DataRow messages into {@code [outBuf, outBuf + outCap)}.
     */
    public int encodePg(
            ResultBatch resultBatch,
            RecordMetadata metadata,
            int columnCount,
            int formatCodeCount,
            BitSet formatCodes,
            int maxRows,
            long outBuf,
            long outCap
    ) {
        if (!resultBatch.canReadByColumn()) {
            return fallback();
        }
        if (maxRows <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_OK;
        }
        if (outCap <= 0) {
            lastRowsWritten = 0;
            lastBytesWritten = 0;
            return NativeEncode.STATUS_BUFFER_FULL;
        }
        if (isNewBatch(resultBatch)) {
            if (!describeAndConfigureIdentitySpecs(resultBatch, metadata, columnCount, true, formatCodeCount, formatCodes)) {
                return fallback();
            }
        } else if (isBatchFallback) {
            return fallback();
        }
        return invoke(
                columnCount,
                NativeEncode.FORMAT_PG,
                0,
                resultBatch.currentRowIndex(),
                maxRows,
                outBuf,
                outCap
        );
    }

    /**
     * Bytes written to {@code outBuf} by the most recent {@code encode*} call.
     */
    public long getLastBytesWritten() {
        return lastBytesWritten;
    }

    /**
     * Complete rows encoded by the most recent {@code encode*} call.
     */
    public int getLastRowsWritten() {
        return lastRowsWritten;
    }

    /**
     * Releases per-query symbol dictionary copies and clears batch cache state while keeping
     * descriptor scratch buffers for subsequent queries on the same connection.
     */
    public void release() {
        describedResult = null;
        describedBatchSeq = -1;
        describedColumnCount = 0;
        isBatchFallback = false;
        lastRowsWritten = 0;
        lastBytesWritten = 0;
        final Throwable failure = scratch.releaseDictionaries(null);
        CairoException.rethrowCleanupFailure(failure);
    }

    private boolean describeAndConfigureIdentitySpecs(
            ResultBatch resultBatch,
            RecordMetadata metadata,
            int columnCount,
            boolean isPg,
            int formatCodeCount,
            @Nullable BitSet formatCodes
    ) {
        for (int i = 0; i < columnCount; i++) {
            if (!isSupportedType(metadata.getColumnType(i), isPg)) {
                markFallback(resultBatch);
                return false;
            }
        }
        final int metaCount = metadata.getColumnCount();
        scratch.ensureBuffers(metaCount, columnCount);
        final BatchView batch = resultBatch.currentBatch();
        final int rowCount = batch.getRowCount();
        final MemoryTracker tracker = resultBatch.getMemoryTracker();
        for (int i = 0; i < columnCount; i++) {
            if (!scratch.describeColumn(batch, metadata, rowCount, i, tracker)) {
                markFallback(resultBatch);
                return false;
            }
            int flags = 0;
            if (isPg && formatCodes != null && formatCodeCount > 0) {
                final boolean isBinary = formatCodeCount > 1 ? formatCodes.get(i) : formatCodes.get(0);
                if (isBinary) {
                    flags = NativeEncode.COL_FLAG_PG_BINARY;
                }
            }
            scratch.putColSpec(i, i, flags);
        }
        describedResult = resultBatch;
        describedBatchSeq = resultBatch.currentBatchSeq();
        describedColumnCount = metaCount;
        isBatchFallback = false;
        return true;
    }

    private boolean describeAndConfigureJsonSpecs(
            ResultBatch resultBatch,
            RecordMetadata metadata,
            IntList columnSkewList,
            int columnCount
    ) {
        final boolean isSkewed = columnSkewList.size() > 0;
        for (int i = 0; i < columnCount; i++) {
            final int srcIndex = isSkewed ? columnSkewList.getQuick(i) : i;
            if (!isSupportedType(metadata.getColumnType(srcIndex), false)) {
                markFallback(resultBatch);
                return false;
            }
        }
        final int metaCount = metadata.getColumnCount();
        scratch.ensureBuffers(metaCount, columnCount);
        final BatchView batch = resultBatch.currentBatch();
        final int rowCount = batch.getRowCount();
        final MemoryTracker tracker = resultBatch.getMemoryTracker();
        for (int i = 0; i < columnCount; i++) {
            final int srcIndex = isSkewed ? columnSkewList.getQuick(i) : i;
            if (!scratch.describeColumn(batch, metadata, rowCount, srcIndex, tracker)) {
                markFallback(resultBatch);
                return false;
            }
            scratch.putColSpec(i, srcIndex, 0);
        }
        describedResult = resultBatch;
        describedBatchSeq = resultBatch.currentBatchSeq();
        describedColumnCount = metaCount;
        isBatchFallback = false;
        return true;
    }

    private int fallback() {
        lastRowsWritten = 0;
        lastBytesWritten = 0;
        return NativeEncode.STATUS_FALLBACK;
    }

    private int invoke(int specCount, int format, int flags, int startRow, int maxRows, long outBuf, long outCap) {
        final long resultAddr = scratch.getResultAddress();
        NativeEncode.encodeBatch(
                scratch.getDescriptorsAddress(),
                describedColumnCount,
                scratch.getSpecsAddress(),
                specCount,
                format,
                flags,
                startRow,
                maxRows,
                outBuf,
                outCap,
                resultAddr
        );
        lastRowsWritten = NativeEncode.resultRowsWritten(resultAddr);
        lastBytesWritten = NativeEncode.resultBytesWritten(resultAddr);
        final int status = NativeEncode.resultStatus(resultAddr);
        if (status == NativeEncode.STATUS_FALLBACK) {
            isBatchFallback = true;
        }
        return status;
    }

    private boolean isNewBatch(ResultBatch resultBatch) {
        return describedResult != resultBatch || describedBatchSeq != resultBatch.currentBatchSeq();
    }

    private void markFallback(ResultBatch resultBatch) {
        describedResult = resultBatch;
        describedBatchSeq = resultBatch.currentBatchSeq();
        describedColumnCount = 0;
        isBatchFallback = true;
    }
}
