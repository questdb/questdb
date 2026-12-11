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

package io.questdb.cairo;

import io.questdb.MessageBus;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

public class SymbolColumnIndexer implements ColumnIndexer, Mutable {

    private static final long SEQUENCE_OFFSET;
    private final int bufferSize;
    private final IndexWriter writer;
    private long buffer;
    private long columnTop;
    private volatile Throwable distressCause;
    private long fd = -1;
    private FilesFacade ff;
    @SuppressWarnings({"FieldCanBeLocal", "FieldMayBeFinal"})
    private volatile long sequence = 0L;

    public SymbolColumnIndexer(CairoConfiguration configuration) {
        this(configuration, IndexType.BITMAP);
    }

    public SymbolColumnIndexer(CairoConfiguration configuration, byte indexType) {
        writer = IndexFactory.createWriter(indexType, configuration);
        bufferSize = 4096 * 1024;
        buffer = Unsafe.malloc(bufferSize, MemoryTag.NATIVE_INDEX_READER);
    }

    @Override
    public void clear() {
        writer.clear();
    }

    @Override
    public void clearCovering() {
        writer.clearCovering();
    }

    @Override
    public void close() {
        releaseIndexWriter();
        if (buffer != 0) {
            fd = -1;
            Unsafe.free(buffer, bufferSize, MemoryTag.NATIVE_INDEX_READER);
            buffer = 0;
        }
    }

    @Override
    public void configureCovering(
            ObjList<CharSequence> coveredColumnNames,
            LongList coveredColumnNameTxns,
            LongList coveredColumnTops,
            IntList coveredColumnShifts,
            IntList coveredColumnIndices,
            IntList coveredColumnTypes,
            int timestampColumnIndex
    ) {
        writer.configureCovering(
                coveredColumnNames, coveredColumnNameTxns, coveredColumnTops, coveredColumnShifts,
                coveredColumnIndices, coveredColumnTypes, timestampColumnIndex);
    }

    @Override
    public void configureCovering(
            LongList coveredColumnAddrs,
            LongList coveredColumnAuxAddrs,
            LongList coveredColumnTops,
            IntList coveredColumnShifts,
            IntList coveredColumnIndices,
            IntList coveredColumnTypes,
            int coverCount,
            int timestampColumnIndex
    ) {
        writer.configureCovering(
                coveredColumnAddrs, coveredColumnAuxAddrs, coveredColumnTops, coveredColumnShifts,
                coveredColumnIndices, coveredColumnTypes, coverCount, timestampColumnIndex);
    }

    @Override
    public void configureFollowerAndWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        configureFollowerAndWriter(path, name, columnNameTxn, columnMem, columnTop, partitionTimestamp, partitionNameTxn, false);
    }

    @Override
    public void configureFollowerAndWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn,
            boolean allowFreshIfMissing
    ) {
        configureFollowerAndWriter(path, name, columnNameTxn, columnMem, columnTop, partitionTimestamp, partitionNameTxn, allowFreshIfMissing, false);
    }

    @Override
    public void configureFollowerAndWriterOrInit(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        configureFollowerAndWriter(path, name, columnNameTxn, columnMem, columnTop, partitionTimestamp, partitionNameTxn, false, true);
    }

    @Override
    public void configureWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        this.columnTop = columnTop;
        try {
            writer.of(path, name, columnNameTxn, partitionTimestamp, partitionNameTxn);
        } catch (Throwable e) {
            this.close();
            throw e;
        }
    }

    @Override
    public void discardAndClose() {
        writer.clearCovering();
        Misc.free(writer);
        if (buffer != 0) {
            fd = -1;
            Unsafe.free(buffer, bufferSize, MemoryTag.NATIVE_INDEX_READER);
            buffer = 0;
        }
    }

    @Override
    public void distress(Throwable cause) {
        distressCause = cause;
    }

    @Override
    public @Nullable Throwable getDistressCause() {
        return distressCause;
    }

    @Override
    public long getFd() {
        return fd;
    }

    @Override
    public long getSequence() {
        return sequence;
    }

    @Override
    public IndexWriter getWriter() {
        return writer;
    }

    @Override
    public void index(FilesFacade ff, long dataColumnFd, long loRow, long hiRow) {
        // A commit with no net new rows (loRow == hiRow, e.g.
        if (hiRow <= loRow) {
            return;
        }
        // while we may have to read column starting with zero offset
        // index values have to be adjusted to partition-level row id
        writer.rollbackConditionally(loRow);

        long lo = Math.max(loRow, columnTop);
        // An indexer configured with configureWriter (no live follower - see its own javadoc) never gets
        // ff/dataColumnFd wired up, on the assumption that nothing indexes through it before a later
        if (hiRow > lo) {
            int bufferCount = (int) (((hiRow - lo) * 4 - 1) / bufferSize + 1);
            for (int i = 0; i < bufferCount; i++) {
                long fileOffset = (lo - columnTop) * 4;
                long bytesToRead = Math.min(bufferSize, (hiRow - lo) * 4);
                long read = ff.read(dataColumnFd, buffer, bytesToRead, fileOffset);
                if (read == -1) {
                    throw CairoException.critical(ff.errno()).put("could not read symbol column during indexing [fd=").put(dataColumnFd)
                            .put(", fileOffset=").put(fileOffset)
                            .put(", bytesToRead=").put(bytesToRead)
                            .put(']');
                }
                long pHi = buffer + read;
                for (long p = buffer; p < pHi; p += 4, lo++) {
                    writer.add(TableUtils.toIndexKey(Unsafe.getInt(p)), lo);
                }
            }
        }
        writer.setMaxValue(hiRow - 1);
    }

    @Override
    public void mergeTentativeIntoActiveIfAny() {
        writer.mergeTentativeIntoActiveIfAny();
    }

    @Override
    public void publishPendingPurges(
            MessageBus messageBus,
            TableToken tableToken,
            int partitionBy,
            int timestampType,
            long currentTableTxn
    ) {
        writer.publishPendingPurges(messageBus, tableToken, partitionBy, timestampType, currentTableTxn);
    }

    @Override
    public void rebuildSidecars() {
        writer.rebuildSidecars();
    }

    @Override
    public void refreshSourceAndIndex(long loRow, long hiRow) {
        index(ff, fd, loRow, hiRow);
    }

    @Override
    public void releaseCoveredColumnReadMappings() {
        writer.releaseCoveredColumnReadMappings();
    }

    public void releaseIndexWriter() {
        Misc.free(writer);
    }

    @Override
    public void releaseIndexWriterNoTruncate() {
        writer.abandon();
    }

    @Override
    public void resetColumnTop() {
        columnTop = 0;
    }

    @Override
    public void rollback(long maxRow) {
        this.writer.rollbackValues(maxRow);
    }

    @Override
    public void seal() {
        writer.seal();
    }

    @Override
    public void setCoveredColumnAddrSizes(LongList dataSizes, LongList auxSizes) {
        writer.setCoveredColumnAddrSizes(dataSizes, auxSizes);
    }

    @Override
    public void setCoveredColumnNameTxns(LongList txns) {
        writer.setCoveredColumnNameTxns(txns);
    }

    @Override
    public void sync(boolean async) {
        writer.sync(async);
    }

    @Override
    public boolean tryLock(long expectedSequence) {
        return Unsafe.cas(this, SEQUENCE_OFFSET, expectedSequence, expectedSequence + 1);
    }

    private void configureFollowerAndWriter(
            Path path,
            CharSequence name,
            long columnNameTxn,
            MemoryMA columnMem,
            long columnTop,
            long partitionTimestamp,
            long partitionNameTxn,
            boolean allowFreshIfMissing,
            boolean isInitIfUninitialised
    ) {
        this.columnTop = columnTop;
        try {
            if (isInitIfUninitialised) {
                this.writer.openOrInit(path, name, columnNameTxn, partitionTimestamp, partitionNameTxn);
            } else {
                this.writer.of(path, name, columnNameTxn, partitionTimestamp, partitionNameTxn, allowFreshIfMissing);
            }
            this.ff = columnMem.getFilesFacade();
            // we don't own the fd, it comes from column mem
            this.fd = columnMem.getFd();
        } catch (Throwable e) {
            this.close();
            throw e;
        }
    }

    static {
        SEQUENCE_OFFSET = Unsafe.getFieldOffset(SymbolColumnIndexer.class, "sequence");
    }
}
