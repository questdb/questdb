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

package io.questdb.cairo.wal;

import io.questdb.cairo.AbstractColumnarRowAppender;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.vm.api.MemoryA;

/**
 * WAL storage implementation of the shared columnar appender.
 */
public class WalColumnarRowAppender extends AbstractColumnarRowAppender {
    private final WalWriter walWriter;

    public WalColumnarRowAppender(WalWriter walWriter) {
        this.walWriter = walWriter;
    }

    @Override
    protected long beginWrite(int rowCount) {
        walWriter.throwIfCommitPrepared("begin a columnar write");
        walWriter.checkDistressed();
        // Column files for a deferred schema change open when the segment rolls.
        // The roll opens an empty segment without copying rows, so it must never
        // find uncommitted rows: the flag is set only after a commit and by
        // rollUncommittedToNewSegment with nothing uncommitted. QWP commit batching
        // keeps rows uncommitted across blocks and relies on this.
        assert !walWriter.rollSegmentOnNextRow || walWriter.getUncommittedRowCount() == 0;
        try {
            if (walWriter.rollSegmentOnNextRow) {
                walWriter.rollSegment();
                walWriter.rollSegmentOnNextRow = false;
            }
        } catch (Throwable e) {
            walWriter.distressed = true;
            throw e;
        }
        return walWriter.getSegmentRowCount();
    }

    @Override
    protected void cancelWrite(long startRowId) {
        walWriter.cancelColumnarWrite(startRowId);
    }

    @Override
    protected void finishWrite(int rowCount, long minTimestamp, long maxTimestamp, boolean outOfOrder) {
        walWriter.finishColumnarWrite(rowCount, minTimestamp, maxTimestamp, outOfOrder);
    }

    @Override
    protected MemoryA getAuxColumn(int columnIndex) {
        return walWriter.getAuxColumn(columnIndex);
    }

    @Override
    protected MemoryA getDataColumn(int columnIndex) {
        return walWriter.getDataColumn(columnIndex);
    }

    @Override
    protected TableRecordMetadata getMetadata() {
        return walWriter.getMetadata();
    }

    @Override
    protected SymbolMapReader getSymbolMapReader(int columnIndex) {
        final SymbolMapReader reader = walWriter.getSymbolMapReader(columnIndex);
        if (reader == null) {
            throw CairoException.nonCritical().put("symbol map reader is not available [column=").put(columnIndex).put(']');
        }
        return reader;
    }

    @Override
    protected void markSymbolMapNull(int columnIndex) {
        walWriter.markSymbolMapNull(columnIndex);
    }

    @Override
    protected void putDesignatedTimestamp(MemoryA dataMem, long timestamp, long rowId) {
        dataMem.putLong128(timestamp, rowId);
    }

    @Override
    protected int resolveSymbol(int columnIndex, CharSequence value, SymbolMapReader reader) {
        return walWriter.resolveSymbol(columnIndex, value, reader);
    }

    @Override
    protected void setRowValueNotNullColumnar(int columnIndex, long rowId) {
        walWriter.setRowValueNotNullColumnar(columnIndex, rowId);
    }

    @Override
    protected void validateDesignatedTimestampBounds(long timestamp) {
        walWriter.validateDesignatedTimestampBounds(timestamp);
    }
}
