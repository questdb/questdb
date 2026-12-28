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

package io.questdb.griffin.engine.ops;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriteMode;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.griffin.engine.table.ShowCreateTableRecordCursorFactory;
import io.questdb.griffin.model.CreateTableColumnModel;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class CreateTableOperationBuilderImpl implements CreateTableOperationBuilder, Mutable {
    private static final IntList castGroups = new IntList();
    private final LowerCaseCharSequenceObjHashMap<CreateTableColumnModel> columnModels = new LowerCaseCharSequenceObjHashMap<>();
    private final LowerCaseCharSequenceIntHashMap columnNameIndexMap = new LowerCaseCharSequenceIntHashMap();
    private final ObjList<CharSequence> columnNames = new ObjList<>();
    private long batchO3MaxLag = -1;
    private long batchSize = -1;
    private int dedupMode = TableUtils.DEDUP_MODE_UPSERT;
    private int defaultSymbolCapacity;
    private long expiryCleanupIntervalMicros;
    private String expiryPredicate;
    private int expiryPredicatePosition;
    private boolean ignoreIfExists = false;
    private boolean isBatchExplicit;
    private ExpressionNode likeTableNameExpr;
    private int maxUncommittedRows;
    private long o3MaxLag = -1;
    private ExpressionNode partitionByExpr;
    // transient field, unoptimized AS SELECT model, used in toSink()
    private QueryModel selectModel;
    private CharSequence selectText;
    private int selectTextPosition;
    private int tableFormat = TableUtils.TABLE_FORMAT_NATIVE;
    private int tableFormatPosition;
    private int tableKind = TableUtils.TABLE_KIND_REGULAR_TABLE;
    private ExpressionNode tableNameExpr;
    private ExpressionNode timestampExpr;
    private int ttlHoursOrMonths;
    private int ttlPosition;
    private Sinkable ttlToSinkOverride;
    private CharSequence volumeAlias;
    private int volumePosition;
    private boolean walEnabled;
    private int writeMode = TableWriteMode.WAL_SEGMENTS;

    /**
     * Whether a CAST clause of CREATE TABLE ... AS SELECT may store a column of type {@code from} as type
     * {@code to}: types of one cast group cast to each other, and every other pair follows
     * {@link ColumnType#isConvertibleFrom}. The record copier implements every pair this accepts.
     */
    public static boolean isCompatibleCast(int from, int to) {
        if (from == to || isIPv4Cast(from, to)) {
            return true;
        }
        if (!hasCastGroup(from) || !hasCastGroup(to)) {
            return ColumnType.isConvertibleFrom(from, to);
        }
        return castGroups.getQuick(ColumnType.tagOf(from)) == castGroups.getQuick(ColumnType.tagOf(to));
    }

    public void addColumnModel(CharSequence columnName, CreateTableColumnModel model) throws SqlException {
        if (columnModels.get(columnName) != null) {
            throw SqlException.duplicateColumn(model.getColumnNamePos(), columnName);
        }
        columnNameIndexMap.put(columnName, columnModels.size());
        columnModels.put(columnName, model);
        columnNames.add(columnName);
    }

    @Override
    public CreateTableOperationImpl build(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            CharSequence sqlText
    ) throws SqlException {
        boolean autoIncludeTs = compiler.getEngine().getConfiguration().isPostingIndexAutoIncludeTimestamp();
        if (selectText != null) {
            CreateTableOperationImpl op = new CreateTableOperationImpl(
                    Chars.toString(sqlText),
                    Chars.toString(tableNameExpr.token),
                    tableNameExpr.position,
                    Chars.toString(selectText),
                    selectTextPosition,
                    ignoreIfExists,
                    getPartitionByFromExpr(),
                    partitionByExpr == null ? 0 : partitionByExpr.position,
                    timestampExpr != null ? Chars.toString(timestampExpr.token) : null,
                    timestampExpr != null ? timestampExpr.position : 0,
                    Chars.toString(volumeAlias),
                    volumePosition,
                    ttlHoursOrMonths,
                    ttlPosition,
                    expiryPredicate,
                    expiryCleanupIntervalMicros,
                    tableFormat,
                    dedupMode,
                    walEnabled,
                    writeMode,
                    defaultSymbolCapacity,
                    maxUncommittedRows,
                    o3MaxLag,
                    columnModels,
                    isBatchExplicit,
                    batchSize,
                    batchO3MaxLag,
                    tableKind,
                    autoIncludeTs
            );
            op.setExpiryPredicatePosition(expiryPredicatePosition);
            return op;
        }

        if (likeTableNameExpr != null) {
            // LIKE copies the schema of the table, so a table the principal may not see fails exactly
            // like a missing one
            final TableToken likeTableNameToken = sqlExecutionContext.getVisibleTableTokenIfExists(likeTableNameExpr.token);
            if (likeTableNameToken == null) {
                throw SqlException.tableDoesNotExist(likeTableNameExpr.position, likeTableNameExpr.token);
            }
            final CreateTableOperationImpl op = new CreateTableOperationImpl(
                    Chars.toString(sqlText),
                    Chars.toString(tableNameExpr.token),
                    tableNameExpr.position,
                    getPartitionByFromExpr(),
                    partitionByExpr == null ? 0 : partitionByExpr.position,
                    Chars.toString(volumeAlias),
                    volumePosition,
                    likeTableNameToken.getTableName(),
                    likeTableNameExpr.position,
                    ignoreIfExists
            );
            return op;
        }

        CreateTableOperationImpl op = new CreateTableOperationImpl(
                Chars.toString(sqlText),
                Chars.toString(tableNameExpr.token),
                tableNameExpr.position,
                getPartitionByFromExpr(),
                partitionByExpr == null ? 0 : partitionByExpr.position,
                Chars.toString(volumeAlias),
                volumePosition,
                ignoreIfExists,
                columnNames,
                columnModels,
                getTimestampIndex(),
                o3MaxLag,
                maxUncommittedRows,
                ttlHoursOrMonths,
                ttlPosition,
                expiryPredicate,
                expiryCleanupIntervalMicros,
                tableFormat,
                dedupMode,
                walEnabled,
                writeMode,
                autoIncludeTs
        );
        op.setExpiryPredicatePosition(expiryPredicatePosition);
        return op;
    }

    @Override
    public void clear() {
        columnNameIndexMap.clear();
        columnNames.clear();
        columnModels.clear();
        isBatchExplicit = false;
        batchO3MaxLag = -1;
        batchSize = -1;
        dedupMode = TableUtils.DEDUP_MODE_UPSERT;
        tableFormat = TableUtils.TABLE_FORMAT_NATIVE;
        tableFormatPosition = 0;
        defaultSymbolCapacity = 0;
        ignoreIfExists = false;
        likeTableNameExpr = null;
        maxUncommittedRows = 0;
        o3MaxLag = -1;
        partitionByExpr = null;
        ttlToSinkOverride = null;
        tableNameExpr = null;
        timestampExpr = null;
        selectText = null;
        selectTextPosition = 0;
        selectModel = null;
        volumeAlias = null;
        volumePosition = 0;
        ttlHoursOrMonths = 0;
        ttlPosition = 0;
        expiryPredicate = null;
        expiryPredicatePosition = 0;
        expiryCleanupIntervalMicros = 0;
        walEnabled = false;
        writeMode = TableWriteMode.WAL_SEGMENTS;
        tableKind = TableUtils.TABLE_KIND_REGULAR_TABLE;
    }

    public int getColumnCount() {
        return columnNames.size();
    }

    public int getColumnIndex(CharSequence columnName) {
        return columnNameIndexMap.get(columnName);
    }

    public @Nullable CreateTableColumnModel getColumnModel(CharSequence columnName) {
        return columnModels.get(columnName);
    }

    public CharSequence getColumnName(int index) {
        return columnNames.get(index);
    }

    public int getPartitionByFromExpr() {
        return partitionByExpr == null ? PartitionBy.NONE : PartitionBy.fromString(partitionByExpr.token);
    }

    @Override
    public QueryModel getQueryModel() {
        return selectModel;
    }

    public CharSequence getSelectText() {
        return selectText;
    }

    public int getTableFormat() {
        return tableFormat;
    }

    public int getTableFormatPosition() {
        return tableFormatPosition;
    }

    @Override
    public CharSequence getTableName() {
        return tableNameExpr.token;
    }

    @Override
    public ExpressionNode getTableNameExpr() {
        return tableNameExpr;
    }

    public ExpressionNode getTimestampExpr() {
        return timestampExpr;
    }

    public int getTimestampIndex() {
        return timestampExpr != null ? getColumnIndex(timestampExpr.token) : -1;
    }

    public int getTtlHoursOrMonths() {
        return ttlHoursOrMonths;
    }

    public CharSequence getVolumeAlias() {
        return volumeAlias;
    }

    public int getWriteMode() {
        return writeMode;
    }

    public boolean isAtomic() {
        return batchSize == -1;
    }

    public boolean isWalEnabled() {
        return walEnabled;
    }

    // Prints the column definitions, as CREATE TABLE and the column list of CREATE MATERIALIZED VIEW write them.
    void columnsToSink(CharSink<?> sink) {
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            if (i > 0) {
                sink.putAscii(", ");
            }
            final CharSequence columnName = columnNames.getQuick(i);
            final CreateTableColumnModel model = columnModels.get(columnName);
            sink.put(columnName);
            sink.putAscii(' ');
            sink.put(ColumnType.nameOf(model.getColumnType()));
            if (ColumnType.isSymbol(model.getColumnType())) {
                symbolClauseToSink(sink, model);
            }
            parquetClauseToSink(sink, model);
        }
    }

    void ttlToSink(CharSink<?> sink) {
        if (ttlToSinkOverride != null) {
            ttlToSinkOverride.toSink(sink);
        } else {
            ShowCreateTableRecordCursorFactory.ttlToSink(ttlHoursOrMonths, sink);
        }
    }

    public void setBatchExplicit(boolean isBatchExplicit) {
        this.isBatchExplicit = isBatchExplicit;
    }

    public void setBatchO3MaxLag(long batchO3MaxLag) {
        this.batchO3MaxLag = batchO3MaxLag;
    }

    public void setBatchSize(long batchSize) {
        this.batchSize = batchSize;
    }

    public void setDedupMode(int dedupMode) {
        this.dedupMode = dedupMode;
    }

    public void setDefaultSymbolCapacity(int defaultSymbolCapacity) {
        this.defaultSymbolCapacity = defaultSymbolCapacity;
    }

    public void setIgnoreIfExists(boolean flag) {
        this.ignoreIfExists = flag;
    }

    public void setLikeTableNameExpr(ExpressionNode expr) {
        this.likeTableNameExpr = expr;
    }

    public void setMaxUncommittedRows(int maxUncommittedRows) {
        this.maxUncommittedRows = maxUncommittedRows;
    }

    public void setO3MaxLag(long o3MaxLag) {
        this.o3MaxLag = o3MaxLag;
    }

    public void setPartitionByExpr(ExpressionNode partitionByExpr) {
        this.partitionByExpr = partitionByExpr;
    }

    @Override
    public void setSelectModel(QueryModel selectModel) {
        this.selectModel = selectModel;
    }

    public void setSelectText(CharSequence selectText, int selectTextPosition) {
        this.selectText = selectText;
        this.selectTextPosition = selectTextPosition;
    }

    public void setTableFormat(int tableFormat) {
        this.tableFormat = tableFormat;
    }

    public void setTableFormatPosition(int tableFormatPosition) {
        this.tableFormatPosition = tableFormatPosition;
    }

    public void setTableNameExpr(ExpressionNode expr) {
        this.tableNameExpr = expr;
    }

    public void setTimestampExpr(ExpressionNode expr) {
        this.timestampExpr = expr;
    }

    public void setTtlHoursOrMonths(int ttlHoursOrMonths) {
        this.ttlHoursOrMonths = ttlHoursOrMonths;
    }

    public void setTtlPosition(int ttlPosition) {
        this.ttlPosition = ttlPosition;
    }

    public void setExpiryPredicate(String expiryPredicate, int expiryPredicatePosition) {
        this.expiryPredicate = expiryPredicate;
        this.expiryPredicatePosition = expiryPredicatePosition;
    }

    public void setExpiryCleanupIntervalMicros(long expiryCleanupIntervalMicros) {
        this.expiryCleanupIntervalMicros = expiryCleanupIntervalMicros;
    }

    public void setTtlToSinkOverride(Sinkable ttlToSinkOverride) {
        this.ttlToSinkOverride = ttlToSinkOverride;
    }

    public void setVolumeAlias(CharSequence volumeAlias, int volumePosition) {
        // set if the "create table" statement contains IN VOLUME 'volumeAlias'.
        // volumePath will be resolved by the compiler
        this.volumeAlias = Chars.toString(volumeAlias);
        this.volumePosition = volumePosition;
    }

    public void setWalEnabled(boolean walEnabled) {
        this.walEnabled = walEnabled;
    }

    public void setWriteMode(int writeMode) {
        this.writeMode = writeMode;
    }

    @Override
    public void toSink(@NotNull CharSink<?> sink) {
        sink.putAscii("create");
        if (!isAtomic()) {
            sink.putAscii(" batch ");
            sink.put(batchSize);
            if (batchO3MaxLag != -1) {
                sink.putAscii(" o3MaxLag ");
                sink.put(batchO3MaxLag);
            }
        } else {
            sink.putAscii(" atomic");
        }
        sink.putAscii(" table ");
        sink.put(getTableNameExpr().token);
        if (selectModel != null) {
            sink.putAscii(" as (");
            selectModel.toSink(sink);
            sink.putAscii(')');
            final ObjList<CharSequence> castColumns = columnModels.keys();
            for (int i = 0, n = castColumns.size(); i < n; i++) {
                final CharSequence column = castColumns.getQuick(i);
                final CreateTableColumnModel model = columnModels.get(column);
                final int type = model.getColumnType();
                if (type > 0) {
                    sink.putAscii(", cast(");
                    sink.put(column);
                    sink.putAscii(" as ");
                    sink.put(ColumnType.nameOf(type));
                    sink.putAscii(':');
                    sink.put(model.getColumnTypePos());
                    if (ColumnType.isSymbol(type)) {
                        symbolClauseToSink(sink, model);
                    }
                } else if (model.isIndexed()) {
                    sink.putAscii(", index(").put(column);
                    sink.putAscii(" capacity ");
                    sink.put(model.getIndexValueBlockSize());
                }
                sink.putAscii(')');
            }
        } else {
            sink.putAscii(" (");
            if (likeTableNameExpr != null) {
                sink.putAscii("like ");
                sink.put(likeTableNameExpr.token);
            } else {
                columnsToSink(sink);
            }
            sink.putAscii(')');
        }
        if (getTimestampExpr() != null) {
            sink.putAscii(" timestamp(");
            sink.put(getTimestampExpr().token);
            sink.putAscii(')');
        }
        if (partitionByExpr != null) {
            sink.putAscii(" partition by ").put(partitionByExpr.token);
            ttlToSink(sink);
            ShowCreateTableRecordCursorFactory.tableFormatToSink(tableFormat, sink);
            if (writeMode == TableWriteMode.DELTA_RUNS) {
                sink.putAscii(" delta");
            } else if (walEnabled) {
                sink.putAscii(" wal");
            }
        }
        if (volumeAlias != null) {
            sink.putAscii(" in volume '").put(volumeAlias).putAscii('\'');
        }
    }

    private static boolean hasCastGroup(int columnType) {
        final int tag = ColumnType.tagOf(columnType);
        return tag < castGroups.size() && castGroups.getQuick(tag) != 0;
    }

    private static boolean isIPv4Cast(int from, int to) {
        return (from == ColumnType.STRING && to == ColumnType.IPv4) || (from == ColumnType.VARCHAR && to == ColumnType.IPv4);
    }

    private static void parquetClauseToSink(@NotNull CharSink<?> sink, CreateTableColumnModel model) {
        int encoding = model.getParquetEncoding();
        int compression = model.getParquetCompression();
        if (encoding < 0 && compression < 0) {
            return;
        }
        sink.putAscii(" parquet(");
        if (encoding >= 0) {
            sink.put(ParquetEncoding.getEncodingName(encoding));
        } else {
            sink.putAscii("default");
        }
        if (compression >= 0) {
            sink.putAscii(", ");
            sink.put(ParquetCompression.getCompressionName(compression));
            int level = model.getParquetCompressionLevel();
            if (level >= 0) {
                sink.putAscii('(');
                sink.put(level);
                sink.putAscii(')');
            }
        }
        sink.putAscii(')');
    }

    private static void symbolClauseToSink(@NotNull CharSink<?> sink, CreateTableColumnModel model) {
        sink.putAscii(" capacity ");
        sink.put(model.getSymbolCapacity());
        if (model.getSymbolCacheFlag()) {
            sink.putAscii(" cache");
        } else {
            sink.putAscii(" nocache");
        }
        if (model.isIndexed()) {
            sink.putAscii(" index");
            byte indexType = model.getIndexType();
            if (indexType != IndexType.BITMAP) {
                sink.putAscii(" type ");
                IndexType.putName(sink, indexType);
            } else {
                sink.putAscii(" capacity ");
                sink.put(model.getIndexValueBlockSize());
            }
        }
    }

    static {
        castGroups.extendAndSet(ColumnType.BOOLEAN, 2);
        castGroups.extendAndSet(ColumnType.BYTE, 1);
        castGroups.extendAndSet(ColumnType.SHORT, 1);
        castGroups.extendAndSet(ColumnType.INT, 1);
        castGroups.extendAndSet(ColumnType.LONG, 1);
        castGroups.extendAndSet(ColumnType.FLOAT, 1);
        castGroups.extendAndSet(ColumnType.DOUBLE, 1);
        castGroups.extendAndSet(ColumnType.DATE, 1);
        castGroups.extendAndSet(ColumnType.TIMESTAMP, 1);
        castGroups.extendAndSet(ColumnType.STRING, 3);
        castGroups.extendAndSet(ColumnType.VARCHAR, 3);
        castGroups.extendAndSet(ColumnType.SYMBOL, 3);
        castGroups.extendAndSet(ColumnType.BINARY, 4);
    }
}
