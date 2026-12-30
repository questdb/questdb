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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.std.IntList;
import org.jetbrains.annotations.Nullable;

public class TableColumnMetadata implements Plannable {
    @Nullable
    private final RecordMetadata metadata;
    private final int originalWriterIndex;
    private final int replacingIndex;
    private final int symbolCapacity;
    private final boolean symbolTableStatic;
    private final int writerIndex;
    private String columnName;
    private int columnType;
    private IntList coveringColumnIndices;
    private boolean dedupKeyFlag;
    private byte indexType;
    private int indexValueBlockCapacity;
    private int parquetEncodingConfig;
    private boolean symbolCacheFlag;

    public TableColumnMetadata(String columnName, int columnType) {
        this(columnName, columnType, null);
    }

    public TableColumnMetadata(String columnName, int columnType, @Nullable RecordMetadata metadata) {
        this(
                columnName,
                columnType,
                IndexType.NONE,
                0,
                false,
                metadata,
                -1,
                false,
                0,
                true,
                0
        );
        // Do not allow using this constructor for symbol types.
        // Use version where you specify symbol table parameters
        assert !ColumnType.isSymbol(columnType);
    }

    public TableColumnMetadata(
            String columnName,
            int columnType,
            byte indexType,
            int indexValueBlockCapacity,
            boolean symbolTableStatic,
            @Nullable RecordMetadata metadata
    ) {
        this(
                columnName,
                columnType,
                indexType,
                indexValueBlockCapacity,
                symbolTableStatic,
                metadata,
                -1,
                false,
                0,
                true,
                0
        );
    }

    public TableColumnMetadata(
            String columnName,
            int columnType,
            byte indexType,
            int indexValueBlockCapacity,
            boolean symbolTableStatic,
            @Nullable RecordMetadata metadata,
            int writerIndex,
            boolean dedupKeyFlag
    ) {
        this(
                columnName,
                columnType,
                indexType,
                indexValueBlockCapacity,
                symbolTableStatic,
                metadata,
                writerIndex,
                dedupKeyFlag,
                0,
                true,
                0
        );
    }

    public TableColumnMetadata(
            String columnName,
            int columnType,
            byte indexType,
            int indexValueBlockCapacity,
            boolean symbolTableStatic,
            @Nullable RecordMetadata metadata,
            int writerIndex,
            boolean dedupKeyFlag,
            int replacingIndex,
            boolean symbolCacheFlag,
            int symbolCapacity
    ) {
        this(columnName, columnType, indexType, indexValueBlockCapacity, symbolTableStatic,
                metadata, writerIndex, dedupKeyFlag, replacingIndex, symbolCacheFlag, symbolCapacity, -1);
    }

    public TableColumnMetadata(
            String columnName,
            int columnType,
            byte indexType,
            int indexValueBlockCapacity,
            boolean symbolTableStatic,
            @Nullable RecordMetadata metadata,
            int writerIndex,
            boolean dedupKeyFlag,
            int replacingIndex,
            boolean symbolCacheFlag,
            int symbolCapacity,
            int originalWriterIndex
    ) {
        this.columnName = columnName;
        this.columnType = columnType;
        this.indexType = indexType;
        this.indexValueBlockCapacity = indexValueBlockCapacity;
        this.symbolTableStatic = symbolTableStatic;
        this.metadata = GenericRecordMetadata.copyOf(metadata);
        this.writerIndex = writerIndex;
        this.dedupKeyFlag = dedupKeyFlag;
        this.replacingIndex = replacingIndex;
        this.symbolCacheFlag = symbolCacheFlag;
        this.symbolCapacity = symbolCapacity;
        this.originalWriterIndex = originalWriterIndex >= 0 ? originalWriterIndex : writerIndex;
    }

    /**
     * A copy of column {@code index} of {@code metadata} named {@code name}, which a metadata owner that changes its
     * columns in place cannot change. The copy describes the column to the factory that reads it, so it leaves out the
     * columns a covering index of the column covers, which only table metadata lists. It keeps the storage identity of
     * the column, so a Parquet export of a scan that renames a table column keeps the table's field id for it.
     */
    public static TableColumnMetadata copyOf(RecordMetadata metadata, int index, String name) {
        return copyOf(metadata, index, name, metadata.isSymbolTableStatic(index), metadata.getMetadata(index));
    }

    /**
     * Copies a projected column with the nested fields and symbol-table capability its reader supplies.
     */
    public static TableColumnMetadata copyOf(RecordMetadata metadata, int index, String name, boolean symbolTableStatic, @Nullable RecordMetadata fields) {
        final TableColumnMetadata source = metadata.getColumnMetadata(index);
        final TableColumnMetadata copy = new TableColumnMetadata(
                name,
                metadata.getColumnType(index),
                metadata.getColumnIndexType(index),
                metadata.getIndexValueBlockCapacity(index),
                symbolTableStatic,
                fields,
                source.getWriterIndex(),
                source.isDedupKeyFlag(),
                source.getReplacingIndex(),
                source.isSymbolCacheFlag(),
                source.getSymbolCapacity(),
                source.getOriginalWriterIndex()
        );
        copy.setParquetEncodingConfig(source.getParquetEncodingConfig());
        return copy;
    }

    /**
     * The column a factory computes with {@code function}, named {@code name}: the type, the static symbol table and
     * the nested metadata of the function, no index, and the default PARQUET(...) setting of the type.
     */
    public static TableColumnMetadata ofFunction(String name, Function function) {
        return new TableColumnMetadata(name, function.getType(), IndexType.NONE, 0,
                function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic(), function.getMetadata());
    }

    /**
     * The column {@code source} as a factory that passes it through describes it, named {@code name}. It keeps what a
     * reader of the column sees: the type, the index, the symbol table, the nested metadata and the PARQUET(...)
     * setting. It leaves out the storage identity of a table column, such as the writer index and the dedup flag, which
     * the output of a factory does not have: a Parquet export takes the writer index of a column for its field id.
     */
    public static TableColumnMetadata passThroughOf(TableColumnMetadata source, String name) {
        return passThroughOf(source, name, source.getColumnType(), source.isSymbolTableStatic());
    }

    /**
     * {@link #passThroughOf(TableColumnMetadata, String)}, with the type and the static symbol table flag the factory
     * reads the column with.
     */
    public static TableColumnMetadata passThroughOf(TableColumnMetadata source, String name, int columnType, boolean isSymbolTableStatic) {
        final TableColumnMetadata copy = new TableColumnMetadata(
                name,
                columnType,
                source.getIndexType(),
                source.getIndexValueBlockCapacity(),
                isSymbolTableStatic,
                source.getMetadata()
        );
        copy.setParquetEncodingConfig(source.getParquetEncodingConfig());
        return copy;
    }

    public String getColumnName() {
        return columnName;
    }

    public int getColumnType() {
        return columnType;
    }

    public IntList getCoveringColumnIndices() {
        return coveringColumnIndices;
    }

    public byte getIndexType() {
        return indexType;
    }

    public int getIndexValueBlockCapacity() {
        return indexValueBlockCapacity;
    }

    @Nullable
    public RecordMetadata getMetadata() {
        return metadata;
    }

    public int getOriginalWriterIndex() {
        return originalWriterIndex;
    }

    public int getParquetEncodingConfig() {
        return parquetEncodingConfig;
    }

    public int getReplacingIndex() {
        return replacingIndex;
    }

    public int getSymbolCapacity() {
        return symbolCapacity;
    }

    public int getWriterIndex() {
        return writerIndex;
    }

    public boolean isCovering() {
        return coveringColumnIndices != null && coveringColumnIndices.size() > 0;
    }

    public boolean isDedupKeyFlag() {
        return dedupKeyFlag;
    }

    public boolean isDeleted() {
        return columnType < 0;
    }

    public boolean isIndexed() {
        return IndexType.isIndexed(indexType);
    }

    public boolean isSymbolCacheFlag() {
        return symbolCacheFlag;
    }

    public boolean isSymbolTableStatic() {
        return symbolTableStatic;
    }

    /**
     * Whether ALTER COLUMN TYPE re-keyed the column, so its writer index differs from the writer index of the column
     * it replaced.
     */
    public boolean isTypeConverted() {
        return writerIndex != originalWriterIndex;
    }

    public void markDeleted() {
        columnType = -Math.abs(columnType);
    }

    public void rename(String name) {
        this.columnName = name;
    }

    public void setCoveringColumnIndices(IntList coveringColumnIndices) {
        this.coveringColumnIndices = coveringColumnIndices;
    }

    public void setDedupKeyFlag(boolean dedupKeyFlag) {
        this.dedupKeyFlag = dedupKeyFlag;
    }

    public void setIndexType(byte indexType) {
        this.indexType = indexType;
    }

    public void setIndexValueBlockCapacity(int indexValueBlockCapacity) {
        this.indexValueBlockCapacity = indexValueBlockCapacity;
    }

    public void setParquetEncodingConfig(int parquetEncodingConfig) {
        this.parquetEncodingConfig = parquetEncodingConfig;
    }

    public void setSymbolCacheFlag(boolean cache) {
        this.symbolCacheFlag = cache;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(columnName);
    }
}
