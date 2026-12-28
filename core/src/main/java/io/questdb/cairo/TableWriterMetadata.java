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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.TableUtils.META_OFFSET_PARTITION_BY;

public class TableWriterMetadata extends AbstractRecordMetadata implements TableMetadata {
    private int dedupMode;
    private long dedupVersion;
    private long expiryCleanupIntervalMicros;
    private String expiryPredicate;
    private int maxUncommittedRows;
    private long metadataVersion;
    private long o3MaxLag;
    private int partitionBy;
    private int storageVersion;
    private int symbolMapCount;
    private int tableFormat;
    private int tableId;
    private TableToken tableToken;
    private int ttlHoursOrMonths;
    private TxReader txReader;
    private boolean walEnabled;
    private int writeMode;

    public TableWriterMetadata(TableToken tableToken) {
        this.tableToken = tableToken;
    }

    @Override
    public void close() {
        // nothing to release
    }

    @Override
    public IntList getCoveringColumnIndices(int columnIndex) {
        return getColumnMetadata(columnIndex).getCoveringColumnIndices();
    }

    @Override
    public int getDedupMode() {
        return dedupMode;
    }

    public long getDedupVersion() {
        return dedupVersion;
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
    public int getParquetEncodingConfig(int columnIndex) {
        return getColumnMetadata(columnIndex).getParquetEncodingConfig();
    }

    @Override
    public int getPartitionBy() {
        return partitionBy;
    }

    public int getReplacingColumnIndex(int columnIndex) {
        return columnMetadata.get(columnIndex).getReplacingIndex();
    }

    /**
     * The storage version stamped into {@code _meta} at {@link TableUtils#META_OFFSET_VERSION}.
     * {@link ColumnType#VERSION} for an ordinary table, raised by
     * {@link ColumnType#storageVersion(boolean, boolean, boolean)} while the table holds composite or Delta
     * partitions or is downgrade-locked, or {@link TableUtils#META_FORMAT_VERSION_DELTA} permanently for a
     * Delta table.
     */
    public int getStorageVersion() {
        return storageVersion;
    }

    @Override
    public boolean getSymbolCacheFlag(int columnIndex) {
        return getColumnMetadata(columnIndex).isSymbolCacheFlag();
    }

    @Override
    public int getSymbolCapacity(int columnIndex) {
        return getColumnMetadata(columnIndex).getSymbolCapacity();
    }

    public int getSymbolMapCount() {
        return symbolMapCount;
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

    @Override
    public boolean hasParquetPartitions() {
        return txReader != null && txReader.hasParquetPartitions();
    }

    @Override
    public boolean isWalEnabled() {
        return walEnabled;
    }

    public final void reload(@NotNull Utf8Sequence metaPath, MemoryMR metaMem) {
        this.partitionBy = metaMem.getInt(META_OFFSET_PARTITION_BY);
        this.columnCount = metaMem.getInt(TableUtils.META_OFFSET_COUNT);
        this.columnNameIndexMap.clear();
        this.tableId = metaMem.getInt(TableUtils.META_OFFSET_TABLE_ID);
        this.maxUncommittedRows = metaMem.getInt(TableUtils.META_OFFSET_MAX_UNCOMMITTED_ROWS);
        this.o3MaxLag = metaMem.getLong(TableUtils.META_OFFSET_O3_MAX_LAG);
        TableUtils.validateMeta(metaPath, metaMem, columnNameIndexMap, ColumnType.VERSION);
        this.timestampIndex = metaMem.getInt(TableUtils.META_OFFSET_TIMESTAMP_INDEX);
        this.columnMetadata.clear();
        this.metadataVersion = metaMem.getLong(TableUtils.META_OFFSET_METADATA_VERSION);
        this.storageVersion = metaMem.getInt(TableUtils.META_OFFSET_VERSION);
        this.dedupVersion = metaMem.getLong(TableUtils.META_OFFSET_DEDUP_VERSION);
        this.walEnabled = metaMem.getBool(TableUtils.META_OFFSET_WAL_ENABLED);
        this.ttlHoursOrMonths = TableUtils.getTtlHoursOrMonths(metaMem);
        this.expiryPredicate = null;
        this.expiryCleanupIntervalMicros = 0;
        this.tableFormat = TableUtils.getTableFormat(metaMem);
        this.writeMode = TableUtils.getWriteMode(metaMem);
        this.dedupMode = TableUtils.getDedupMode(metaMem);

        long offset = TableUtils.getColumnNameOffset(columnCount);
        this.symbolMapCount = 0;
        columnNameIndexMap.clear();
        boolean hasParquetEncodingConfig = TableUtils.hasParquetEncodingConfig(metaMem);
        // don't create strings in this loop, we already have them in columnNameIndexMap
        for (int i = 0; i < columnCount; i++) {
            CharSequence name = metaMem.getStrA(offset);
            assert name != null;
            int type = TableUtils.getColumnType(metaMem, i);
            String nameStr = Chars.toString(name);
            int replacingIndex = TableUtils.getReplacingColumnIndex(metaMem, i);
            int origWriterIndex = TableUtils.getReplacingChainHead(metaMem, i);
            WriterTableColumnMetadata colMeta = new WriterTableColumnMetadata(
                    nameStr,
                    type,
                    TableUtils.getColumnIndexType(metaMem, i),
                    TableUtils.getIndexBlockCapacity(metaMem, i),
                    true,
                    null,
                    i,
                    TableUtils.getSymbolCapacity(metaMem, i),
                    TableUtils.isColumnDedupKey(metaMem, i),
                    replacingIndex,
                    TableUtils.isSymbolCached(metaMem, i),
                    origWriterIndex
            );
            colMeta.setParquetEncodingConfig(hasParquetEncodingConfig ? TableUtils.getParquetEncodingConfig(metaMem, i) : 0);
            columnMetadata.add(colMeta);
            if (type > -1) {
                columnNameIndexMap.put(nameStr, i);
                if (ColumnType.isSymbol(type)) {
                    symbolMapCount++;
                }
            }
            offset += Vm.getStorageLength(name);
        }
        long metaSize = metaMem.size();
        if (offset < metaSize) {
            for (int i = 0; i < columnCount; i++) {
                if (TableUtils.isColumnCovering(metaMem, i)) {
                    if (offset + Integer.BYTES > metaSize) {
                        break;
                    }
                    int includeCount = metaMem.getInt(offset);
                    offset += Integer.BYTES;
                    if (includeCount > 0 && offset + (long) includeCount * Integer.BYTES <= metaSize) {
                        IntList indices = new IntList(includeCount);
                        for (int j = 0; j < includeCount; j++) {
                            indices.add(metaMem.getInt(offset));
                            offset += Integer.BYTES;
                        }
                        columnMetadata.getQuick(i).setCoveringColumnIndices(indices);
                    } else if (includeCount > 0) {
                        break;
                    }
                }
            }
        }

        // Trailing row-expiry policy section. Use the shared offset + predicate-length helpers so this
        // stays byte-identical with TableReaderMetadata's reader, independent of the covering-population
        // loop above.
        if (TableUtils.isMetaFormatAtLeast(metaMem, TableUtils.META_FORMAT_MINOR_VERSION_EXPIRE_ROWS)) {
            long policyOffset = TableUtils.getMetaExpiryPolicyOffset(metaMem, columnCount);
            if (policyOffset >= 0 && policyOffset + Integer.BYTES <= metaSize) {
                long predicateStorageLength = TableUtils.getMetaExpiryPredicateStorageLength(metaMem, policyOffset, metaSize);
                if (predicateStorageLength >= 0) {
                    CharSequence pred = metaMem.getStrA(policyOffset);
                    if (pred != null && pred.length() > 0) {
                        this.expiryPredicate = Chars.toString(pred);
                    }
                    policyOffset += predicateStorageLength;
                    if (policyOffset + Long.BYTES <= metaSize) {
                        this.expiryCleanupIntervalMicros = metaMem.getLong(policyOffset);
                    }
                }
            }
        }
    }

    public void setDedupMode(int dedupMode) {
        this.dedupMode = dedupMode;
    }

    public void setDedupVersion(long value) {
        this.dedupVersion = value;
    }

    public void setMaxUncommittedRows(int rows) {
        this.maxUncommittedRows = rows;
    }

    public void setMetadataVersion(long value) {
        this.metadataVersion = value;
    }

    public void setO3MaxLag(long o3MaxLagUs) {
        this.o3MaxLag = o3MaxLagUs;
    }

    public void setStorageVersion(int storageVersion) {
        this.storageVersion = storageVersion;
    }

    public void setTableFormat(int tableFormat) {
        this.tableFormat = tableFormat;
    }

    public void setTtlHoursOrMonths(int ttlHoursOrMonths) {
        this.ttlHoursOrMonths = ttlHoursOrMonths;
    }

    public void setExpiry(String predicate, long cleanupIntervalMicros) {
        this.expiryPredicate = predicate;
        this.expiryCleanupIntervalMicros = cleanupIntervalMicros;
    }

    public void setTxReader(TxReader txReader) {
        this.txReader = txReader;
    }

    public void setWriteMode(int writeMode) {
        this.writeMode = writeMode;
    }

    public void updateTableToken(TableToken tableToken) {
        this.tableToken = tableToken;
    }

    void addColumn(
            CharSequence name,
            int type,
            byte indexType,
            int indexValueBlockCapacity,
            int columnIndex,
            int symbolCapacity,
            boolean isDedupKey,
            int replacingIndex,
            boolean isSymbolCached
    ) {
        int origWriterIndex = columnIndex;
        if (replacingIndex >= 0 && replacingIndex < columnMetadata.size()) {
            origWriterIndex = columnMetadata.get(replacingIndex).getOriginalWriterIndex();
        }
        String str = name.toString();
        columnNameIndexMap.put(str, columnMetadata.size());
        columnMetadata.add(
                new WriterTableColumnMetadata(
                        str,
                        type,
                        indexType,
                        indexValueBlockCapacity,
                        true,
                        null,
                        columnIndex,
                        symbolCapacity,
                        isDedupKey,
                        replacingIndex,
                        isSymbolCached,
                        origWriterIndex
                )
        );
        columnCount++;
        if (ColumnType.isSymbol(type)) {
            symbolMapCount++;
        }
    }

    void clearTimestampIndex() {
        this.timestampIndex = -1;
    }

    void removeColumn(int columnIndex) {
        TableColumnMetadata deletedMeta = columnMetadata.getQuick(columnIndex);
        if (ColumnType.isSymbol(deletedMeta.getColumnType())) {
            symbolMapCount--;
        }
        deletedMeta.markDeleted();
        columnNameIndexMap.remove(deletedMeta.getColumnName());
    }

    void renameColumn(CharSequence name, CharSequence newName) {
        final int columnIndex = columnNameIndexMap.removeEntry(name);
        String newNameStr = Chars.toString(newName);
        columnNameIndexMap.put(newNameStr, columnIndex);

        TableColumnMetadata oldColumnMetadata = columnMetadata.get(columnIndex);
        oldColumnMetadata.rename(newNameStr);
    }

    void updateColumnSymbolCapacity(int columnIndex, int newSymbolCapacity) {
        TableColumnMetadata oldMeta = columnMetadata.getQuick(columnIndex);
        assert oldMeta.getColumnType() == ColumnType.SYMBOL;

        var newColumnMetadata = new WriterTableColumnMetadata(
                oldMeta.getColumnName(),
                ColumnType.SYMBOL,
                oldMeta.getIndexType(),
                oldMeta.getIndexValueBlockCapacity(),
                oldMeta.isSymbolTableStatic(),
                null,
                columnIndex,
                newSymbolCapacity,
                oldMeta.isDedupKeyFlag(),
                oldMeta.getReplacingIndex(),
                oldMeta.isSymbolCacheFlag(),
                oldMeta.getOriginalWriterIndex()
        );
        newColumnMetadata.setParquetEncodingConfig(oldMeta.getParquetEncodingConfig());
        // Preserve the covering-index schema across a symbol-capacity change.
        // The covering column indices (and, derived from them, the column's
        // covering flag) live on the column metadata; rebuilding the column to
        // change its capacity must carry them over, otherwise the next
        // rewriteAndSwapMetadata() persists a _meta with no covering flag/section
        // and every reader thereafter sees the posting index as non-covering.
        newColumnMetadata.setCoveringColumnIndices(oldMeta.getCoveringColumnIndices());
        columnMetadata.set(columnIndex, newColumnMetadata);
    }

    protected static class WriterTableColumnMetadata extends TableColumnMetadata {

        public WriterTableColumnMetadata(
                String nameStr,
                int type,
                byte indexType,
                int indexBlockCapacity,
                boolean symbolTableStatic,
                RecordMetadata parent,
                int writerIndex,
                int symbolCapacity,
                boolean isDedupKey,
                int replacingIndex,
                boolean symbolCached,
                int originalWriterIndex
        ) {
            super(
                    nameStr,
                    type,
                    indexType,
                    indexBlockCapacity,
                    symbolTableStatic,
                    parent,
                    writerIndex,
                    isDedupKey,
                    replacingIndex,
                    symbolCached,
                    symbolCapacity,
                    originalWriterIndex
            );
        }
    }
}
