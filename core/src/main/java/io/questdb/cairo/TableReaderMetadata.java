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

import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;

import static io.questdb.cairo.TableUtils.validationException;

public class TableReaderMetadata extends AbstractRecordMetadata implements TableMetadata {
    protected final CairoConfiguration configuration;
    private final IntList columnOrderList = new IntList();
    private final FilesFacade ff;
    private final LowerCaseCharSequenceIntHashMap tmpValidationMap = new LowerCaseCharSequenceIntHashMap();
    private int dedupMode;
    private long dedupVersion;
    private long expiryCleanupIntervalMicros;
    private String expiryPredicate;
    private boolean isCopy;
    private boolean isSoftLink;
    private int maxUncommittedRows;
    private MemoryCARW metaCopyMem; // used when loadFrom() called
    private MemoryMR metaMem;
    private long metadataVersion;
    private long o3MaxLag;
    private int partitionBy;
    private Path path;
    private int plen;
    private int tableFormat;
    private int tableId;
    private TableToken tableToken;
    private TableReaderMetadataTransitionIndex transitionIndex;
    private MemoryMR transitionMeta;
    private int ttlHoursOrMonths;
    private boolean walEnabled;
    private int writeMode;
    private int writerColumnCount;

    public TableReaderMetadata(CairoConfiguration configuration, TableToken tableToken) {
        try {
            this.configuration = configuration;
            this.ff = configuration.getFilesFacade();
            this.tableToken = tableToken;
            this.path = new Path();
            this.path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
            this.plen = path.size();
            this.isSoftLink = Files.isSoftLink(path.$());
            this.metaMem = Vm.getCMRInstance();
            this.metaCopyMem = Vm.getCARWInstance(ff.getPageSize(), Integer.MAX_VALUE, MemoryTag.NATIVE_METADATA_READER);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    // This constructor used to read random metadata files.
    public TableReaderMetadata(CairoConfiguration configuration) {
        this.configuration = configuration;
        this.ff = configuration.getFilesFacade();
        this.tableToken = null;
        this.metaMem = Vm.getCMRInstance();
    }

    public TableReaderMetadataTransitionIndex applyTransition() {
        // Swap meta and transitionMeta. It's fine if we're dealing with
        // a metadata copy and metaMem wasn't initialized.
        MemoryMR temp = this.metaMem;
        this.metaMem = this.transitionMeta;
        transitionMeta = temp;
        isCopy = false;
        Misc.free(transitionMeta); // memory is safe to double close, do not assign null to transitionMeta
        Misc.free(metaCopyMem); // close copy memory in case if it was in-use

        return applyTransition0(metaMem, columnCount);
    }

    public TableReaderMetadataTransitionIndex applyTransitionFrom(TableReaderMetadata srcMeta) {
        copyMemFrom(srcMeta);
        isCopy = true;
        Misc.free(metaMem);
        Misc.free(transitionMeta);

        return applyTransition0(metaCopyMem, columnCount);
    }

    @Override
    public void clear() {
        super.clear();
        Misc.free(metaMem);
        Misc.free(metaCopyMem);
        Misc.free(transitionMeta);
        isCopy = false;
        partitionBy = 0;
        walEnabled = false;
        metadataVersion = 0;
        tableId = 0;
        maxUncommittedRows = 0;
        o3MaxLag = 0;
        ttlHoursOrMonths = 0;
        expiryPredicate = null;
        expiryCleanupIntervalMicros = 0;
        tableFormat = TableUtils.TABLE_FORMAT_NATIVE;
        writeMode = TableWriteMode.WAL_SEGMENTS;
        dedupMode = TableUtils.DEDUP_MODE_UPSERT;
        writerColumnCount = 0;
    }

    @Override
    public void close() {
        metaMem = Misc.free(metaMem);
        metaCopyMem = Misc.free(metaCopyMem);
        transitionMeta = Misc.free(transitionMeta);
        path = Misc.free(path);
        isCopy = false;
    }

    /**
     * Fills a writer's metadata from the _meta this reader holds. Unlike a load from the table directory,
     * it cannot see a file that another writer has put there since.
     */
    public void copyTo(TableWriterMetadata target) {
        if (!isCopy) {
            target.reload(path, metaMem);
        } else {
            try (CopiedMetaMemory mem = new CopiedMetaMemory(metaCopyMem)) {
                target.reload(path, mem);
            }
        }
    }

    /**
     * Copies the reader's raw {@code _meta} bytes into {@code mem}. The bytes may be a stale private copy:
     * a pooled reader copy snapshots {@code _meta} at its own transaction, and
     * {@code TableWriter.writeStorageVersionToMeta} rewrites the storage version in place without bumping
     * the metadata version, so the reader never reloads it. A caller that serializes a table image must
     * therefore derive {@link TableUtils#META_OFFSET_VERSION} from the {@code _txn} it ships rather than
     * from these bytes (see {@code DatabaseCheckpointAgent.checkpointCreate} and
     * {@code COMPOSITE_PARTITIONS.md} section "Downgrade caveat").
     */
    public void dumpTo(MemoryMA mem) {
        // This may be mmapped _meta file or its copy.
        final MemoryR metaMem = getMetaMem();
        // Since _meta files are immutable and get updated with a single atomic rename
        // operation replacing the old file with the new one, it's ok to clone the metadata
        // by copying metaMem's contents. Even if _meta file was already replaced, the file
        // should be still kept on disk until inode's ref counter is above zero.
        long len = metaMem.size();
        for (long p = 0; p < len; p++) {
            mem.putByte(metaMem.getByte(p));
        }
    }

    @Override
    public IntList getCoveringColumnIndices(int columnIndex) {
        return getColumnMetadata(columnIndex).getCoveringColumnIndices();
    }

    @Override
    public int getDedupMode() {
        return dedupMode;
    }

    /**
     * The metadata version of the last dedup-setting change ({@code _meta} offset 64): enabling or disabling dedup,
     * changing its keys, dropping a key or changing a key's type. Stored dedup sort claims name this version.
     */
    public long getDedupVersion() {
        return dedupVersion;
    }

    public int getDenseSymbolIndex(int columnIndex) {
        return ((TableReaderMetadataColumn) columnMetadata.getQuick(columnIndex)).getDenseSymbolIndex();
    }

    /**
     * Resolve stable IDs through type changes that preceded Delta activation.
     */
    public int getHistoricalWriterIndex(int columnId, int columnType) {
        final MemoryR memory = getMetaMem();
        for (int writer = writerColumnCount - 1; writer >= 0; writer--) {
            if (Math.abs(TableUtils.getColumnType(memory, writer)) == columnType
                    && TableUtils.getReplacingChainHead(memory, writer) == columnId) {
                return writer;
            }
        }
        throw CairoException.critical(0).put("historical column is absent from metadata [columnId=").put(columnId).put(']');
    }

    @Override
    public long getExpiryCleanupIntervalMicros() {
        return expiryCleanupIntervalMicros;
    }

    @Override
    public String getExpiryPredicate() {
        return expiryPredicate;
    }

    @Override
    public int getIndexBlockCapacity(int columnIndex) {
        return getColumnMetadata(columnIndex).getIndexValueBlockCapacity();
    }

    @Override
    public byte getIndexType(int columnIndex) {
        return getColumnMetadata(columnIndex).getIndexType();
    }

    @Override
    public int getMaxUncommittedRows() {
        return maxUncommittedRows;
    }

    @Override
    public long getMetadataVersion() {
        return metadataVersion;
    }

    @Override
    public long getO3MaxLag() {
        return o3MaxLag;
    }

    @Override
    public int getPartitionBy() {
        return partitionBy;
    }

    @Override
    public boolean getSymbolCacheFlag(int columnIndex) {
        return getColumnMetadata(columnIndex).isSymbolCacheFlag();
    }

    @Override
    public int getSymbolCapacity(int columnIndex) {
        return getColumnMetadata(columnIndex).getSymbolCapacity();
    }

    @Override
    public int getTableFormat() {
        return tableFormat;
    }

    @Override
    public int getTableId() {
        return tableId;
    }

    @Override
    public CharSequence getTableName() {
        return tableToken.getTableName();
    }

    @Override
    public TableToken getTableToken() {
        return tableToken;
    }

    @Override
    public int getTtlHoursOrMonths() {
        return ttlHoursOrMonths;
    }

    @Override
    public int getWriteMode() {
        return writeMode;
    }

    public int getWriterColumnCount() {
        return writerColumnCount;
    }

    /**
     * Includes tombstoned columns, which can still be keys of historical Delta Runs.
     */
    public CharSequence getWriterColumnName(int writerIndex) {
        if (writerIndex < 0 || writerIndex >= writerColumnCount) {
            throw CairoException.critical(0).put("invalid historical writer column [index=").put(writerIndex).put(']');
        }
        final MemoryR memory = getMetaMem();
        long offset = TableUtils.getColumnNameOffset(writerColumnCount);
        for (int i = 0; i < writerIndex; i++) {
            offset += Vm.getStorageLength(memory.getStrA(offset));
        }
        return memory.getStrA(offset);
    }

    public boolean isSoftLink() {
        return isSoftLink;
    }

    @Override
    public boolean isWalEnabled() {
        return walEnabled;
    }

    public void loadFrom(TableReaderMetadata srcMeta) {
        assert tableToken.equals(srcMeta.tableToken);
        // Copy src meta memory.
        copyMemFrom(srcMeta);
        // Now, read it.
        try {
            isCopy = true;
            Misc.free(metaMem);
            readFromMem(metaCopyMem);
        } catch (Throwable e) {
            clear();
            throw e;
        }
    }

    public void loadMetadata(LPSZ path) {
        try {
            isCopy = false;
            Misc.free(metaCopyMem);
            metaMem.smallFile(ff, path, MemoryTag.NATIVE_TABLE_READER);
            TableUtils.validateMeta(path, metaMem, null, ColumnType.VERSION);
            readFromMem(metaMem);
        } catch (Throwable e) {
            clear();
            throw e;
        }
    }

    public void loadMetadata() {
        final long spinLockTimeout = configuration.getSpinLockTimeout();
        final MillisecondClock millisecondClock = configuration.getMillisecondClock();
        long deadline = configuration.getMillisecondClock().getTicks() + spinLockTimeout;
        path.trimTo(plen).concat(TableUtils.META_FILE_NAME);
        boolean existenceChecked = false;
        while (true) {
            try {
                loadMetadata(path.$());
                return;
            } catch (CairoException ex) {
                if (!existenceChecked) {
                    path.trimTo(plen).slash();
                    if (!ff.exists(path.$())) {
                        throw CairoException.tableDoesNotExist(tableToken.getTableName());
                    }
                    path.trimTo(plen).concat(TableUtils.META_FILE_NAME).$();
                }
                existenceChecked = true;
                TableUtils.handleMetadataLoadException(tableToken, deadline, ex, millisecondClock, spinLockTimeout);
            }
        }
    }

    public boolean prepareTransition(long txnMetadataVersion) {
        if (transitionMeta == null) {
            transitionMeta = Vm.getCMRInstance();
        }

        path.trimTo(plen).concat(TableUtils.META_FILE_NAME);
        transitionMeta.smallFile(ff, path.$(), MemoryTag.NATIVE_TABLE_READER);
        if (transitionMeta.size() >= TableUtils.META_OFFSET_METADATA_VERSION + 8
                && txnMetadataVersion != transitionMeta.getLong(TableUtils.META_OFFSET_METADATA_VERSION)) {
            // No match
            return false;
        }

        tmpValidationMap.clear();
        TableUtils.validateMeta(path, transitionMeta, tmpValidationMap, ColumnType.VERSION);
        return true;
    }

    public void readFromMem(MemoryR mem) {
        int columnCount = mem.getInt(TableUtils.META_OFFSET_COUNT);
        this.writerColumnCount = columnCount;
        int timestampIndex = mem.getInt(TableUtils.META_OFFSET_TIMESTAMP_INDEX);
        this.partitionBy = mem.getInt(TableUtils.META_OFFSET_PARTITION_BY);
        this.tableId = mem.getInt(TableUtils.META_OFFSET_TABLE_ID);
        this.maxUncommittedRows = mem.getInt(TableUtils.META_OFFSET_MAX_UNCOMMITTED_ROWS);
        this.o3MaxLag = mem.getLong(TableUtils.META_OFFSET_O3_MAX_LAG);
        this.metadataVersion = mem.getLong(TableUtils.META_OFFSET_METADATA_VERSION);
        this.walEnabled = mem.getBool(TableUtils.META_OFFSET_WAL_ENABLED);
        this.ttlHoursOrMonths = TableUtils.getTtlHoursOrMonths(mem);
        this.expiryPredicate = null;
        this.expiryCleanupIntervalMicros = 0;
        this.tableFormat = TableUtils.getTableFormat(mem);
        this.writeMode = TableUtils.getWriteMode(mem);
        this.dedupMode = TableUtils.getDedupMode(mem);
        this.dedupVersion = mem.getLong(TableUtils.META_OFFSET_DEDUP_VERSION);
        this.columnMetadata.clear();
        this.timestampIndex = -1;

        TableUtils.buildColumnListFromMetadataFile(mem, columnCount, columnOrderList);
        this.columnNameIndexMap.clear();

        boolean hasParquetEncodingConfig = TableUtils.hasParquetEncodingConfig(mem);
        for (int i = 0, n = columnOrderList.size(); i < n; i += 3) {
            int writerIndex = columnOrderList.get(i);
            if (writerIndex < 0) {
                continue;
            }
            int stableIndex = i / 3;
            CharSequence name = mem.getStrA(columnOrderList.get(i + 1));
            int denseSymbolIndex = columnOrderList.get(i + 2);

            assert name != null;
            int columnType = TableUtils.getColumnType(mem, writerIndex);

            if (columnType > -1) {
                int origWriterIndex = TableUtils.getReplacingChainHead(mem, writerIndex);
                String colName = Chars.toString(name);
                TableReaderMetadataColumn colMeta = new TableReaderMetadataColumn(
                        colName,
                        columnType,
                        TableUtils.getColumnIndexType(mem, writerIndex),
                        TableUtils.getIndexBlockCapacity(mem, writerIndex),
                        true,
                        null,
                        writerIndex,
                        TableUtils.isColumnDedupKey(mem, writerIndex),
                        denseSymbolIndex,
                        stableIndex,
                        TableUtils.isSymbolCached(mem, writerIndex),
                        TableUtils.getSymbolCapacity(mem, writerIndex),
                        origWriterIndex
                );
                colMeta.setParquetEncodingConfig(hasParquetEncodingConfig ? TableUtils.getParquetEncodingConfig(mem, writerIndex) : 0);
                columnMetadata.add(colMeta);
                int denseIndex = columnMetadata.size() - 1;
                if (!columnNameIndexMap.put(colName, denseIndex)) {
                    throw validationException(mem).put("Duplicate column [name=").put(name).put("] at ").put(i);
                }
                if (writerIndex == timestampIndex) {
                    this.timestampIndex = denseIndex;
                }
            }
        }
        this.columnCount = columnMetadata.size();
        readCoveringColumnData(mem, columnCount);
        readExpiryPolicy(mem, columnCount);
    }

    public void updateTableToken(TableToken tableToken) {
        this.tableToken = tableToken;
    }

    private TableReaderMetadataTransitionIndex applyTransition0(MemoryR newMetaMem, int existingColumnCount) {
        columnNameIndexMap.clear();

        int columnCount = newMetaMem.getInt(TableUtils.META_OFFSET_COUNT);
        this.writerColumnCount = columnCount;
        assert columnCount >= existingColumnCount;
        columnMetadata.setPos(columnCount);
        int timestampIndex = newMetaMem.getInt(TableUtils.META_OFFSET_TIMESTAMP_INDEX);
        this.tableId = newMetaMem.getInt(TableUtils.META_OFFSET_TABLE_ID);
        this.metadataVersion = newMetaMem.getLong(TableUtils.META_OFFSET_METADATA_VERSION);
        this.maxUncommittedRows = newMetaMem.getInt(TableUtils.META_OFFSET_MAX_UNCOMMITTED_ROWS);
        this.o3MaxLag = newMetaMem.getLong(TableUtils.META_OFFSET_O3_MAX_LAG);
        this.walEnabled = newMetaMem.getBool(TableUtils.META_OFFSET_WAL_ENABLED);
        this.ttlHoursOrMonths = TableUtils.getTtlHoursOrMonths(newMetaMem);
        this.tableFormat = TableUtils.getTableFormat(newMetaMem);
        this.writeMode = TableUtils.getWriteMode(newMetaMem);
        this.dedupMode = TableUtils.getDedupMode(newMetaMem);
        this.dedupVersion = newMetaMem.getLong(TableUtils.META_OFFSET_DEDUP_VERSION);

        int shiftLeft = 0, existingIndex = 0;
        TableUtils.buildColumnListFromMetadataFile(newMetaMem, columnCount, columnOrderList);
        int newColumnCount = newMetaMem.getInt(TableUtils.META_OFFSET_COUNT);

        if (transitionIndex == null) {
            transitionIndex = new TableReaderMetadataTransitionIndex();
        } else {
            transitionIndex.clear();
        }

        TableUtils.buildColumnListFromMetadataFile(newMetaMem, newColumnCount, columnOrderList);
        boolean hasParquetEncodingConfig = TableUtils.hasParquetEncodingConfig(newMetaMem);
        for (int i = 0, n = columnOrderList.size(); i < n; i += 3) {
            int stableIndex = i / 3;
            int writerIndex = columnOrderList.get(i);
            if (writerIndex < 0) {
                continue;
            }
            CharSequence name = newMetaMem.getStrA(columnOrderList.get(i + 1));
            assert name != null;
            int denseSymbolIndex = columnOrderList.get(i + 2);
            int newColumnType = TableUtils.getColumnType(newMetaMem, writerIndex);
            int columnType = TableUtils.getColumnType(newMetaMem, writerIndex);
            byte indexType = TableUtils.getColumnIndexType(newMetaMem, writerIndex);
            boolean isDedupKey = TableUtils.isColumnDedupKey(newMetaMem, writerIndex);
            int indexBlockCapacity = TableUtils.getIndexBlockCapacity(newMetaMem, writerIndex);
            boolean symbolIsCached = TableUtils.isSymbolCached(newMetaMem, writerIndex);
            int symbolCapacity = TableUtils.getSymbolCapacity(newMetaMem, writerIndex);
            int origWriterIndex = TableUtils.getReplacingChainHead(newMetaMem, writerIndex);
            TableReaderMetadataColumn existing = null;
            String newName;

            if (existingIndex < existingColumnCount) {
                existing = (TableReaderMetadataColumn) columnMetadata.getQuick(existingIndex);
                int existingStableIndex = existing.getStableIndex();
                if (existingStableIndex > stableIndex && columnType < 0) {
                    // This column must be deleted so existing dense columns do not contain it
                    continue;
                }
            }

            // index structure is
            // [action: deleted | reused, copy from:int index]
            // "copy from" >= 0 indicates that column is to be copied from old position
            // "copy from" < 0  indicates that column is new and should be taken from updated metadata position
            // "copy from" == Integer.MIN_VALUE  indicates that column is deleted for good and should not be re-added from any source

            int outIndex = existingIndex - shiftLeft;
            if (newColumnType < 0) {
                shiftLeft++; // Deleted in new
                if (existing != null) {
                    transitionIndex.markDeleted(existingIndex);
                }
            } else {
                // existing column
                boolean rename = existing != null && !Chars.equals(existing.getColumnName(), name);
                newName = rename || existing == null ? Chars.toString(name) : existing.getColumnName();

                if (rename
                        || existing == null
                        || existing.getWriterIndex() != writerIndex
                        || existing.getIndexType() != indexType
                        || existing.getIndexValueBlockCapacity() != indexBlockCapacity
                        || existing.isDedupKeyFlag() != isDedupKey
                        || existing.getDenseSymbolIndex() != denseSymbolIndex
                        || existing.getStableIndex() != stableIndex
                ) {
                    // new
                    columnMetadata.setQuick(
                            outIndex,
                            new TableReaderMetadataColumn(
                                    newName,
                                    columnType,
                                    indexType,
                                    indexBlockCapacity,
                                    true,
                                    null,
                                    writerIndex,
                                    isDedupKey,
                                    denseSymbolIndex,
                                    stableIndex,
                                    symbolIsCached,
                                    symbolCapacity,
                                    origWriterIndex
                            )
                    );
                    if (existing != null) {
                        // column deleted at existingIndex
                        transitionIndex.markDeleted(existingIndex);
                    }
                    transitionIndex.markCopyFrom(outIndex, writerIndex);
                } else {
                    // reuse
                    columnMetadata.setQuick(outIndex, existing);
                    transitionIndex.markReusedAction(outIndex, existingIndex);
                    if (existingIndex > outIndex) {
                        // mark to do nothing with existing column, this may be overwritten later
                        transitionIndex.markReplaced(existingIndex);
                    }
                }
                // SET PARQUET changes no column file, so a reused column must take the new config here
                columnMetadata.getQuick(outIndex).setParquetEncodingConfig(
                        hasParquetEncodingConfig ? TableUtils.getParquetEncodingConfig(newMetaMem, writerIndex) : 0
                );
                columnNameIndexMap.put(newName, outIndex);
                if (timestampIndex == writerIndex) {
                    this.timestampIndex = outIndex;
                }
            }
            existingIndex++;
        }

        columnMetadata.setPos(existingIndex - shiftLeft);
        this.columnCount = columnMetadata.size();
        if (timestampIndex < 0) {
            this.timestampIndex = timestampIndex;
        }

        readCoveringColumnData(newMetaMem, newColumnCount);
        readExpiryPolicy(newMetaMem, newColumnCount);
        return transitionIndex;
    }

    private void copyMemFrom(TableReaderMetadata srcMeta) {
        final MemoryR srcMetaMem = srcMeta.getMetaMem();
        long len = srcMetaMem.size();
        metaCopyMem.jumpTo(0);
        for (long p = 0; p < len; p++) {
            metaCopyMem.putByte(srcMetaMem.getByte(p));
        }
    }

    private MemoryR getMetaMem() {
        return !isCopy ? metaMem : metaCopyMem;
    }

    private void readExpiryPolicy(MemoryR mem, int columnCount) {
        this.expiryPredicate = null;
        this.expiryCleanupIntervalMicros = 0;
        if (!TableUtils.isMetaFormatAtLeast(mem, TableUtils.META_FORMAT_MINOR_VERSION_EXPIRE_ROWS)) {
            return;
        }
        long offset = TableUtils.getMetaExpiryPolicyOffset(mem, columnCount);
        long memSize = mem.size();
        if (offset < 0 || offset + Integer.BYTES > memSize) {
            return;
        }
        long predicateStorageLength = TableUtils.getMetaExpiryPredicateStorageLength(mem, offset, memSize);
        if (predicateStorageLength < 0) {
            return;
        }
        CharSequence pred = mem.getStrA(offset);
        if (pred != null && pred.length() > 0) {
            this.expiryPredicate = Chars.toString(pred);
        }
        offset += predicateStorageLength;
        if (offset + Long.BYTES <= memSize) {
            this.expiryCleanupIntervalMicros = mem.getLong(offset);
        }
    }

    private void readCoveringColumnData(MemoryR mem, int columnCount) {
        // applyTransition0() reuses the column objects whose index type did not change, and DROP INDEX
        // plus ADD INDEX of the same type without INCLUDE keeps the index type, so a reused column can
        // still hold the covering list of the dropped index. The writer omits the covering trailer
        // when no column covers, hence the reset before any early return.
        for (int i = 0, n = columnMetadata.size(); i < n; i++) {
            columnMetadata.getQuick(i).setCoveringColumnIndices(null);
        }
        long memSize = mem.size();
        // Compute offset past all column names
        long offset = TableUtils.getColumnNameOffset(columnCount);
        for (int i = 0; i < columnCount; i++) {
            if (offset + Integer.BYTES > memSize) {
                return;
            }
            int strLen = mem.getInt(offset);
            offset += Vm.getStorageLength(strLen);
        }
        if (offset >= memSize) {
            return;
        }

        // Read covering column indices for each column that has the covering flag
        for (int i = 0; i < columnCount; i++) {
            boolean isCovering = TableUtils.isColumnCovering(mem, i);
            if (isCovering) {
                if (offset + Integer.BYTES > mem.size()) {
                    break;
                }
                int includeCount = mem.getInt(offset);
                offset += Integer.BYTES;
                if (includeCount > 0 && offset + (long) includeCount * Integer.BYTES <= mem.size()) {
                    IntList indices = new IntList(includeCount);
                    for (int j = 0; j < includeCount; j++) {
                        indices.add(mem.getInt(offset));
                        offset += Integer.BYTES;
                    }
                    // Find the corresponding TableColumnMetadata for writerIndex i
                    for (int k = 0, n = columnMetadata.size(); k < n; k++) {
                        if (columnMetadata.getQuick(k).getWriterIndex() == i) {
                            columnMetadata.getQuick(k).setCoveringColumnIndices(indices);
                            break;
                        }
                    }
                } else if (includeCount > 0) {
                    break;
                }
            }
        }
    }

    /**
     * Presents a copied _meta as mapped memory, which is what metadata validation takes.
     */
    private static final class CopiedMetaMemory extends MemoryCMRImpl {
        CopiedMetaMemory(MemoryCARW copy) {
            pageAddress = copy.addressOf(0);
            size = copy.getAppendOffset();
        }

        @Override
        public void close() {
            // The reader owns the memory.
            pageAddress = 0;
            size = 0;
        }
    }
}
