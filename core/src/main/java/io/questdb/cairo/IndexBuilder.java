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

import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMAR;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;

/**
 * Rebuild index independently of TableWriter
 * Main purpose is for support cases when table data is corrupt and TableWriter cannot be opened
 */
public class IndexBuilder extends RebuildColumnBase {
    private static final Log LOG = LogFactory.getLog(IndexBuilder.class);
    private final CairoConfiguration configuration;
    // Scratch lists used by configureCoveringIfNeeded. Kept as instance
    // fields so a single-column reindex avoids allocations across partitions.
    private final IntList coveringIndices = new IntList();
    private final ObjList<CharSequence> coveringNames = new ObjList<>();
    private final LongList coveringNameTxns = new LongList();
    private final IntList coveringShifts = new IntList();
    private final LongList coveringTops = new LongList();
    private final IntList coveringTypes = new IntList();
    private final MemoryMAR ddlMem;
    private final PostingIndexUtils.RebuildSealTxn rebuildSealTxn = new PostingIndexUtils.RebuildSealTxn();
    private final PostingIndexUtils.SealedFileRemover sealedFileRemover = new PostingIndexUtils.SealedFileRemover();
    private int commitMode = CommitMode.NOSYNC;
    private byte indexType = IndexType.BITMAP;
    private SymbolColumnIndexer indexer;

    public IndexBuilder(CairoConfiguration configuration) {
        super(configuration);
        this.configuration = configuration;
        ddlMem = Vm.getPMARInstance(configuration);
        indexer = new SymbolColumnIndexer(configuration, indexType);
        unsupportedColumnMessage = "Column is not indexed";
    }

    @Override
    public void clear() {
        super.clear();
        // ddlMem is idempotent, we can call close() as many times as we need,
        // but we reuse Java object after memory is closed (method of() will reopen memory)
        ddlMem.close();
        indexer.clear();
    }

    @Override
    public void close() {
        super.close();
        Misc.free(indexer);
    }

    /**
     * Sets the commit mode of the rebuilds that follow. REINDEX and ATTACH rebuild a posting index in place, under a
     * column name txn whose generations a queued seal purge may still name. Under a mode that promises power-loss
     * durability, such a rebuild fsyncs the generation it reserves before it unlinks the old key, and the rebuilt key
     * before it removes the generations that key superseded, so no crash loses the record of the highest generation.
     * The default, {@link CommitMode#NOSYNC}, takes no barriers. It suits UPDATE, which rebuilds under a new column
     * name txn that only its own commit publishes, and under SYNC fsyncs the partition directory before that commit.
     */
    public void setCommitMode(int commitMode) {
        this.commitMode = commitMode;
    }

    private void createKeyFile(
            FilesFacade ff,
            CharSequence columnName,
            int indexValueBlockCapacity,
            int plen,
            long columnNameTxn,
            long startSealTxn
    ) {
        LPSZ lpsz = IndexFactory.keyFileName(indexType, path.trimTo(plen), columnName, columnNameTxn);
        try {
            LOG.info().$("writing ").$(path).$();
            ddlMem.smallFile(ff, lpsz, MemoryTag.MMAP_TABLE_WRITER);
            if (IndexType.isPosting(indexType)) {
                PostingIndexWriter.initKeyMemory(ddlMem, startSealTxn);
            } else {
                IndexFactory.initKeyMemory(indexType, ddlMem, indexValueBlockCapacity);
            }
        } catch (CairoException e) {
            // looks like we could not create key file properly
            // lets not leave half-baked file sitting around
            LOG.error()
                    .$("could not create index [name=").$(path)
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();
            if (!ff.removeQuiet(lpsz)) {
                LOG.error()
                        .$("could not remove '").$(path).$("'. Please remove MANUALLY.")
                        .$("[errno=").$(ff.errno())
                        .I$();
            }
            throw e;
        } finally {
            // this close() closes the underlying file, but ddlMem object remains reusable
            ddlMem.close();
            path.trimTo(plen);
        }
    }

    private void createValueFile(FilesFacade ff, CharSequence columnName, long columnNameTxn, int plen, long sealTxn) {
        if (!ff.touch(IndexFactory.valueFileName(indexType, path.trimTo(plen), columnName, columnNameTxn, sealTxn))) {
            throw CairoException.critical(ff.errno()).put("could not create index [name=").put(path).put(']');
        }
    }

    private void removeFile(FilesFacade ff, LPSZ path) {
        LOG.info().$("deleting ").$(path).$();
        if (!ff.removeQuiet(path)) {
            int errno = ff.errno();
            if (!ff.exists(path)) {
                // This is fine, index can be corrupt, rewriting is what we try to do here
                LOG.info().$("index file did not exist, file will be re-written [path=").$(path).I$();
            } else {
                throw CairoException.critical(errno).put("could not remove index file [file=").put(this.path).put(']');
            }
        }
    }

    /**
     * Removes the sealed files of the posting column instance, except generation {@code keepSealTxn}, or all of them
     * for -1. The rebuilt key no longer names them, so a file that does not go costs only disk space: the next
     * rebuild starts past its sealTxn and removes it, and the column purge removes it with the column version.
     */
    private void removeSealedFiles(FilesFacade ff, CharSequence columnName, long columnNameTxn, int plen, long keepSealTxn) {
        if (sealedFileRemover.removeExcept(ff, path, plen, columnName, columnNameTxn, keepSealTxn)) {
            LOG.error().$("could not remove superseded posting index files [path=").$(path.trimTo(plen))
                    .$(", column=").$safe(columnName)
                    .I$();
        }
    }

    private void replaceIndexFiles(
            FilesFacade ff,
            CharSequence columnName,
            long columnNameTxn,
            int indexValueBlockCapacity,
            int plen,
            boolean hasRows
    ) {
        if (IndexType.isPosting(indexType)) {
            final long startSealTxn = rebuildSealTxn.next(ff, path, plen, columnName, columnNameTxn);
            if (hasRows || startSealTxn > 0) {
                // Reserve a fresh value filename before unlinking the old key. If creating the key fails, the
                // next REINDEX can still see this generation even when the old key was its only evidence.
                createValueFile(ff, columnName, columnNameTxn, plen, startSealTxn);
                syncRebuildFile(ff, path.$(), plen);
                removeFile(ff, PostingIndexUtils.keyFileName(path.trimTo(plen), columnName, columnNameTxn));
                createKeyFile(ff, columnName, indexValueBlockCapacity, plen, columnNameTxn, startSealTxn);
                if (!hasRows) {
                    // The empty key must retain the old counter after the sweep removes the reservation.
                    syncRebuildFile(ff, PostingIndexUtils.keyFileName(path.trimTo(plen), columnName, columnNameTxn), plen);
                }
            } else {
                removeFile(ff, PostingIndexUtils.keyFileName(path.trimTo(plen), columnName, columnNameTxn));
            }
            if (hasRows) {
                // The covering descriptor has no sealTxn. The seal replaces it and its sweep removes the old generations.
                TableUtils.removeExistingOrFail(ff, PostingIndexUtils.coverInfoFileName(path.trimTo(plen), columnName, columnNameTxn));
            } else {
                removeSealedFiles(ff, columnName, columnNameTxn, plen, -1);
            }
        } else {
            removeFile(ff, IndexFactory.keyFileName(indexType, path.trimTo(plen), columnName, columnNameTxn));
            removeFile(ff, IndexFactory.valueFileName(indexType, path.trimTo(plen), columnName, columnNameTxn, 0));
            if (hasRows) {
                createKeyFile(ff, columnName, indexValueBlockCapacity, plen, columnNameTxn, 0);
                createValueFile(ff, columnName, columnNameTxn, plen, 0);
            }
        }
    }

    private void syncRebuildFile(FilesFacade ff, LPSZ file, int plen) {
        if (CommitMode.isPowerLossDurable(commitMode)) {
            TableUtils.fsyncFileDurable(ff, file);
            TableUtils.fsyncDirDurable(ff, path.trimTo(plen).$());
        }
    }

    protected void doReindex(
            FilesFacade ff,
            ColumnVersionReader columnVersionReader,
            int columnWriterIndex,
            CharSequence columnName,
            long partitionNameTxn,
            long partitionSize,
            long partitionTimestamp,
            int timestampType,
            int partitionBy,
            int indexValueBlockCapacity,
            byte indexType,
            RecordMetadata metadata,
            int columnIndex
    ) {
        // Update index type and recreate indexer if needed
        if (this.indexType != indexType) {
            this.indexType = indexType;
            Misc.free(indexer);
            indexer = new SymbolColumnIndexer(configuration, indexType);
        }
        final int trimTo = path.size();
        TableUtils.setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
        try {
            final int plen = path.size();

            if (ff.exists(path.$())) {
                long columnNameTxn = columnVersionReader.getColumnNameTxn(partitionTimestamp, columnWriterIndex);
                final long columnTop = columnVersionReader.getColumnTop(partitionTimestamp, columnWriterIndex);
                final boolean hasRows = columnTop >= 0 && partitionSize > columnTop;
                replaceIndexFiles(ff, columnName, columnNameTxn, indexValueBlockCapacity, plen, hasRows);

                if (hasRows) {
                    long columnDataFd = TableUtils.openRO(ff, TableUtils.dFile(path.trimTo(plen), columnName, columnNameTxn), LOG);
                    try {
                        indexer.configureWriter(path.trimTo(plen), columnName, columnNameTxn, columnTop, partitionTimestamp, partitionNameTxn);
                        // REINDEX rebuilds an index for already-committed
                        // data; tag the seal's chain entry with the current
                        // _txn (no +1) so a subsequent recovery walk does
                        // not mis-classify the rebuilt index as abandoned.
                        // The currentTableTxn field is populated by
                        // RebuildColumnBase before doReindex runs; if it
                        // was not set the entry stays at txnAtSeal=-1 and
                        // publishToChain's assert fires loudly rather than
                        // silently using the buggy 0L fallback. Must come
                        // AFTER configureWriter (its inner of(...) close()s
                        // any prior writer state and the close path resets
                        // pendingTxnAtSeal).
                        if (IndexType.isPosting(this.indexType) && currentTableTxn >= 0) {
                            indexer.getWriter().setNextTxnAtSeal(currentTableTxn);
                        }
                        // Configure covering BEFORE seal: if the index has
                        // INCLUDE columns, the seal path emits the .pci and
                        // .pc<N>.*.* sidecar files. Without this configure
                        // call, the rebuild drops the old sidecars and the
                        // seal recreates only .pk + .pv, leaving covering
                        // queries to silently fall back to the slower
                        // column-file read path.
                        configureCoveringIfNeeded(metadata, columnIndex, columnVersionReader, partitionTimestamp);
                        indexer.index(ff, columnDataFd, columnTop, partitionSize);
                        indexer.seal();
                        if (IndexType.isPosting(this.indexType)) {
                            final LPSZ keyFile = PostingIndexUtils.keyFileName(path.trimTo(plen), columnName, columnNameTxn);
                            final long liveSealTxn = PostingIndexUtils.readSealTxnFromKeyFile(ff, keyFile);
                            if (liveSealTxn < 0) {
                                throw CairoException.critical(0).put("could not read rebuilt posting index head [path=").put(path).put(']');
                            }
                            syncRebuildFile(ff, keyFile, plen);
                            removeSealedFiles(ff, columnName, columnNameTxn, plen, liveSealTxn);
                        }
                    } finally {
                        ff.close(columnDataFd);
                        indexer.clear();
                    }
                } else {
                    LOG.info().$("column is empty in partition [path=").$(path).I$();
                }
            } else {
                LOG.info().$("partition does not exist [path=").$(path).I$();
            }
        } finally {
            path.trimTo(trimTo);
        }
    }

    private void configureCoveringIfNeeded(
            RecordMetadata metadata,
            int columnIndex,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    ) {
        if (metadata == null || columnIndex < 0 || columnIndex >= metadata.getColumnCount()) {
            return;
        }
        if (!IndexType.isPosting(this.indexType)) {
            return;
        }
        TableColumnMetadata colMeta = metadata.getColumnMetadata(columnIndex);
        IntList coveringWriterIndices = colMeta.getCoveringColumnIndices();
        if (coveringWriterIndices == null || coveringWriterIndices.size() == 0) {
            return;
        }
        coveringNames.clear();
        coveringNameTxns.clear();
        coveringTops.clear();
        coveringShifts.clear();
        coveringIndices.clear();
        coveringTypes.clear();
        for (int i = 0, n = coveringWriterIndices.size(); i < n; i++) {
            int covWriterIdx = coveringWriterIndices.getQuick(i);
            // Resolve writer→dense index. For freshly-loaded TableReaderMetadata
            // (no DROPs yet) dense and writer indices match; for general
            // metadata we walk the column list. coverCount is small (a handful
            // of INCLUDE columns), so the linear scan is negligible.
            int denseCovIdx = -1;
            for (int k = 0, m = metadata.getColumnCount(); k < m; k++) {
                if (metadata.getColumnMetadata(k).getWriterIndex() == covWriterIdx) {
                    denseCovIdx = k;
                    break;
                }
            }
            if (denseCovIdx < 0) {
                // Covering column was dropped — record an "absent" slot. The
                // seal records this as type=-1 and skips the read.
                coveringNames.add(null);
                coveringNameTxns.add(TableUtils.COLUMN_NAME_TXN_NONE);
                coveringTops.add(0);
                coveringShifts.add(0);
                coveringIndices.add(-1);
                coveringTypes.add(-1);
                continue;
            }
            int covType = metadata.getColumnType(denseCovIdx);
            coveringNames.add(metadata.getColumnName(denseCovIdx));
            coveringNameTxns.add(columnVersionReader.getColumnNameTxn(partitionTimestamp, covWriterIdx));
            coveringTops.add(PostingIndexUtils.coveredColumnTop(columnVersionReader.getColumnTop(partitionTimestamp, covWriterIdx)));
            coveringShifts.add(ColumnType.pow2SizeOf(covType));
            coveringIndices.add(covWriterIdx);
            coveringTypes.add(covType);
        }
        // PostingIndexWriter compares the timestamp parameter against
        // coveredColumnIndices, which we just populated with writer
        // indices. RecordMetadata.getTimestampIndex() returns a DENSE
        // position, so translate to writer space first; otherwise after
        // DROP COLUMN before the timestamp the two index spaces diverge
        // and a covered column whose writer index happens to equal the
        // timestamp's dense position gets misclassified as the
        // designated timestamp.
        int tsDense = metadata.getTimestampIndex();
        int tsWriter = tsDense >= 0 ? metadata.getWriterIndex(tsDense) : -1;
        indexer.configureCovering(coveringNames, coveringNameTxns, coveringTops, coveringShifts,
                coveringIndices, coveringTypes, tsWriter);
    }

    @Override
    protected boolean isSupportedColumn(RecordMetadata metadata, int columnIndex) {
        return metadata.isColumnIndexed(columnIndex);
    }
}
