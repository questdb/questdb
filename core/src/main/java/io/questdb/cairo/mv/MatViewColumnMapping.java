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

package io.questdb.cairo.mv;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.cairo.wal.WriterRowUtils;
import io.questdb.griffin.LoopingRecordToRowCopier;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.Decimal256;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.Long256Acceptor;
import io.questdb.std.Long256FromCharSequenceDecoder;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import io.questdb.std.str.HashCachingDirectString;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Builds the record-to-row copier that a materialized view refresh writes the view's rows with, from the
 * columns of the compiled view query to the view's columns.
 * <p>
 * A view whose SQL names its columns, see {@link io.questdb.griffin.SqlExecutionContext#hasViewSqlGeneratedColumnNames()},
 * maps by name: each query column goes to the view column of the same name, compared case-insensitively. A
 * view column that no query column names gets NULL, and a query column the view lacks is ignored. When every
 * query column goes to the view column at its own position and the view has no other column, the mapping is
 * the identity, and the copier is the one positional copy generates, with no projection, as for every view
 * whose columns match its SQL's output one to one. Otherwise a {@link SelectedRecord} projects the matched
 * query columns, in query order, and a {@link ListColumnFilter} names the view column each of them goes to.
 * <p>
 * A view whose SQL relies on generated column names copies by position: generated names change with the
 * server version and the {@code cairo.sql.column.alias.*} settings, so a view created under other rules has
 * column names its SQL no longer produces. Query column i goes to the view's i-th column. A column the view dropped
 * keeps its slot in the view's table, with a negative type, so past such a slot a view column's slot is not its
 * position, and the copy projects the query's columns as a name mapping does.
 * <p>
 * Every mapped pair must have a copier conversion, {@link RecordToRowCopierUtils#isCopierConvertible(int, int)};
 * a pair without one fails with the {@code inconvertible types} error, which names both columns and both types.
 */
public final class MatViewColumnMapping {

    private MatViewColumnMapping() {
    }

    /**
     * Replays a record that made the copier throw a value conversion error through a looping copier, into a row
     * that discards the values, to find the column whose value does not convert. The generated copiers do not
     * know which column they convert; the looping copier does. Returns the column's position in the copier, for
     * {@link #getQueryColumnIndex(RecordToRowCopier, int)} and {@link #getViewColumnIndex(RecordToRowCopier, int)},
     * or -1 when the replay names no column.
     * <p>
     * The copy stops at the first column whose value does not convert, and so does the replay. The replay names
     * that column when the copier's own conversion failed there, with the error's message. A conversion that the
     * writer row performs itself, such as text to UUID, keeps its error as it is: the row the replay copies into
     * runs those conversions, with the writer row's code, only to stop where the writer row stopped, and the
     * replay then names no column. Without that, the replay would pass over such a column and could name a later
     * one whose value fails with the same message.
     */
    public static int findFailingColumn(
            SqlExecutionContext context,
            RecordToRowCopier copier,
            RecordMetadata queryMetadata,
            RecordMetadata viewMetadata,
            Record record,
            CharSequence errorMessage
    ) {
        final ColumnTypes fromTypes;
        final ColumnFilter toColumnFilter;
        final Record fromRecord;
        if (copier instanceof MappedRecordToRowCopier mapped && mapped.projection != null) {
            fromTypes = mapped.fromTypes;
            toColumnFilter = mapped.viewColumnFilter;
            mapped.projection.of(record);
            fromRecord = mapped.projection;
        } else {
            fromTypes = queryMetadata;
            final EntityColumnFilter entityColumnFilter = new EntityColumnFilter();
            entityColumnFilter.of(queryMetadata.getColumnCount());
            toColumnFilter = entityColumnFilter;
            fromRecord = record;
        }
        final ConversionCheckingRow row = new ConversionCheckingRow(viewMetadata);
        final int position = new LoopingRecordToRowCopier(fromTypes, viewMetadata, toColumnFilter)
                .findFailingColumn(context, fromRecord, row, errorMessage);
        return row.hasConversionFailed ? -1 : position;
    }

    /**
     * Returns the query column that the copier reads at the given position.
     */
    public static int getQueryColumnIndex(RecordToRowCopier copier, int position) {
        if (copier instanceof MappedRecordToRowCopier mapped && mapped.queryColumnIndexes != null) {
            return mapped.queryColumnIndexes.getQuick(position);
        }
        return position;
    }

    /**
     * Returns the projection that the copier reads the query's record through, or null when the copier reads the
     * record as it is, for an identity mapping, which a positional copy is unless a view column sits in a slot past a
     * dropped column's.
     */
    @TestOnly
    public static @Nullable SelectedRecord getRecordProjection(@Nullable RecordToRowCopier copier) {
        return copier instanceof MappedRecordToRowCopier mapped ? mapped.projection : null;
    }

    /**
     * Returns the view column that the copier writes at the given position.
     */
    public static int getViewColumnIndex(RecordToRowCopier copier, int position) {
        if (copier instanceof MappedRecordToRowCopier mapped && mapped.viewColumnFilter != null) {
            return mapped.viewColumnFilter.getColumnIndexFactored(position);
        }
        return position;
    }

    /**
     * Returns the copier that writes the query's records into the view's rows. With {@code isPositional} set, query
     * column i goes to the view's i-th column, past the slots of the columns the view dropped, and the caller has
     * already checked that the query has as many columns as the view. Otherwise the columns map by name.
     *
     * @throws CairoException when a mapped pair has no copier conversion, or the query does not produce the view's
     *                        designated timestamp under its name
     */
    public static RecordToRowCopier newRecordToRowCopier(
            BytecodeAssembler asm,
            RecordMetadata queryMetadata,
            RecordMetadata viewMetadata,
            boolean isPositional,
            CairoConfiguration configuration
    ) {
        final int queryColumnCount = queryMetadata.getColumnCount();
        assert !isPositional || queryColumnCount == TableUtils.compressColumnCount(viewMetadata);
        final IntList queryColumnIndexes = new IntList(queryColumnCount);
        final ListColumnFilter viewColumnFilter = new ListColumnFilter(queryColumnCount);
        ObjList<SymbolColumnBinding> symbolBindings = null;
        BitSet symbolViewWriterCols = null;
        // a positional copy writes every view column, so the slots past the last one it writes are dropped columns'
        boolean isIdentity = isPositional || queryColumnCount == viewMetadata.getColumnCount();
        int viewColumnIndex = -1;
        for (int i = 0; i < queryColumnCount; i++) {
            viewColumnIndex = isPositional
                    ? nextViewColumnIndex(viewMetadata, viewColumnIndex)
                    : viewMetadata.getColumnIndexQuiet(queryMetadata.getColumnName(i));
            if (viewColumnIndex < 0) {
                // the view has no column of this name, the copier skips the query column
                isIdentity = false;
                continue;
            }
            checkConvertible(queryMetadata, i, viewMetadata, viewColumnIndex);
            isIdentity &= viewColumnIndex == i;
            queryColumnIndexes.add(i);
            // ListColumnFilter holds 1-based column indexes
            viewColumnFilter.add(viewColumnIndex + 1);
            if (ColumnType.isSymbol(queryMetadata.getColumnType(i))
                    && ColumnType.isSymbol(viewMetadata.getColumnType(viewColumnIndex))
                    && queryMetadata.isSymbolTableStatic(i)) {
                if (symbolBindings == null) {
                    symbolBindings = new ObjList<>(2);
                    symbolViewWriterCols = new BitSet();
                }
                final int writerCol = viewMetadata.getWriterIndex(viewColumnIndex);
                symbolBindings.add(new SymbolColumnBinding(i, writerCol));
                symbolViewWriterCols.set(writerCol);
            }
        }

        // A materialized view always has a designated timestamp.
        final int viewTimestampIndex = viewMetadata.getTimestampIndex();
        assert viewTimestampIndex > -1;
        if (!viewColumnFilter.contains(viewTimestampIndex + 1)) {
            // A row cannot be written without its designated timestamp.
            throw CairoException.nonCritical()
                    .put("materialized view query does not produce the designated timestamp column [column=")
                    .put(viewMetadata.getColumnName(viewTimestampIndex))
                    .put(']');
        }

        if (isIdentity) {
            if (symbolBindings == null) {
                return newIdentityCopier(asm, queryMetadata, viewMetadata, configuration);
            }
            final ArrayColumnTypes nonSymbolFromTypes = new ArrayColumnTypes();
            boolean hasNonSymbolColumns = false;
            for (int i = 0; i < queryColumnCount; i++) {
                final int fromType = queryMetadata.getColumnType(i);
                if (i != viewTimestampIndex && !isTranslatedSymbolPair(queryMetadata, i, viewMetadata, i)) {
                    nonSymbolFromTypes.add(fromType);
                    if (!ColumnType.isNull(fromType)) {
                        hasNonSymbolColumns = true;
                    }
                } else {
                    nonSymbolFromTypes.add(ColumnType.NULL);
                }
            }
            final RecordToRowCopier nonSymbolCopier = hasNonSymbolColumns
                    ? newIdentityCopier(asm, nonSymbolFromTypes, viewMetadata, configuration)
                    : null;
            return new MappedRecordToRowCopier(
                    nonSymbolCopier,
                    null,
                    null,
                    null,
                    symbolBindings,
                    symbolViewWriterCols
            );
        }

        final ArrayColumnTypes fromTypes = new ArrayColumnTypes();
        final ArrayColumnTypes nonSymbolFromTypes = symbolBindings != null ? new ArrayColumnTypes() : null;
        boolean hasNonSymbolColumns = false;
        for (int i = 0, n = queryColumnIndexes.size(); i < n; i++) {
            final int qCol = queryColumnIndexes.getQuick(i);
            final int vCol = viewColumnFilter.getColumnIndexFactored(i);
            final int fromType = queryMetadata.getColumnType(qCol);
            fromTypes.add(fromType);
            if (nonSymbolFromTypes != null) {
                if (vCol != viewTimestampIndex && !isTranslatedSymbolPair(queryMetadata, qCol, viewMetadata, vCol)) {
                    nonSymbolFromTypes.add(fromType);
                    if (!ColumnType.isNull(fromType)) {
                        hasNonSymbolColumns = true;
                    }
                } else {
                    nonSymbolFromTypes.add(ColumnType.NULL);
                }
            }
        }
        final RecordToRowCopier baseCopier;
        if (nonSymbolFromTypes == null) {
            baseCopier = RecordToRowCopierUtils.generateCopier(asm, fromTypes, viewMetadata, viewColumnFilter, configuration);
        } else if (hasNonSymbolColumns) {
            baseCopier = RecordToRowCopierUtils.generateCopier(asm, nonSymbolFromTypes, viewMetadata, viewColumnFilter, configuration);
        } else {
            baseCopier = null;
        }
        return new MappedRecordToRowCopier(
                baseCopier,
                fromTypes,
                queryColumnIndexes,
                viewColumnFilter,
                symbolBindings,
                symbolViewWriterCols
        );
    }

    /**
     * Binds the copier's static SYMBOL-to-SYMBOL column pairs to the active cursor, WAL writer,
     * and per-view translation cache. Call after the cursor has yielded its first row and
     * {@link WalWriter#newRow(long)} has run any pending segment roll.
     */
    public static void prepareSymbolTranslation(
            RecordToRowCopier copier,
            RecordCursor cursor,
            WalWriter walWriter,
            MatViewSymbolTranslationCache cache
    ) {
        prepareSymbolTranslation(copier, cursor, walWriter, cache, null);
    }

    /**
     * Binds the copier's static SYMBOL-to-SYMBOL column pairs to the active cursor, WAL writer,
     * per-view translation cache, and optional per-refresh {@link MemoryTracker}. Call after the
     * cursor has yielded its first row and {@link WalWriter#newRow(long)} has run any pending
     * segment roll.
     */
    public static void prepareSymbolTranslation(
            RecordToRowCopier copier,
            RecordCursor cursor,
            WalWriter walWriter,
            MatViewSymbolTranslationCache cache,
            @Nullable MemoryTracker memoryTracker
    ) {
        if (copier instanceof MappedRecordToRowCopier mapped && mapped.hasTranslatedSymbols()) {
            mapped.prepareSymbolTranslation(cursor, walWriter, cache, memoryTracker);
        } else if (cache.hasColumnCaches()) {
            cache.close();
        } else {
            cache.releaseTransactionKeys();
        }
    }

    /**
     * Clears transient cursor and WAL writer references held by the copier for the current batch.
     */
    public static void resetSymbolTranslation(RecordToRowCopier copier) {
        if (copier instanceof MappedRecordToRowCopier mapped && mapped.hasTranslatedSymbols()) {
            mapped.resetSymbolTranslation();
        }
    }

    /**
     * Re-evaluates what the name mapping that {@code summary} describes leaves out against {@code viewMetadata}.
     * Returns null when {@code summary} is null or describes a positional copy, which knows no query column names
     * and whose validation is invalidated by a view schema change.
     */
    public static @Nullable Summary resummarize(@Nullable Summary summary, RecordMetadata viewMetadata) {
        if (summary == null || summary.queryColumnNames == null) {
            return null;
        }
        return summarize(summary.queryColumnNames, viewMetadata, null, null);
    }

    /**
     * Returns what the mapping from the query's columns to the view's leaves out, see {@link Summary}: nothing for a
     * positional copy, which fills every view column from the query column at its position.
     */
    public static Summary summarize(RecordMetadata queryMetadata, RecordMetadata viewMetadata, boolean isPositional) {
        return isPositional ? Summary.EMPTY : summarize(queryMetadata, viewMetadata, null);
    }

    /**
     * Returns what a name mapping from the query's columns to the view's leaves out, see {@link Summary}. The view
     * has the columns of {@code viewMetadata}, and also {@code addedViewColumnName} when not null, a column the view
     * is about to gain.
     */
    public static Summary summarize(
            RecordMetadata queryMetadata,
            RecordMetadata viewMetadata,
            @Nullable CharSequence addedViewColumnName
    ) {
        final ObjList<String> queryColumnNames = new ObjList<>(queryMetadata.getColumnCount());
        for (int i = 0, n = queryMetadata.getColumnCount(); i < n; i++) {
            queryColumnNames.add(Chars.toString(queryMetadata.getColumnName(i)));
        }
        return summarize(queryColumnNames, viewMetadata, addedViewColumnName, null);
    }

    /**
     * Returns what the name mapping that {@code summary} describes leaves out once the view gains the column
     * {@code addedViewColumnName}: the query columns stay those of the mapping's compile, and the view has the
     * columns of {@code viewMetadata} and the added one. Returns null, an unknown mapping, when {@code summary} is
     * null or describes a positional copy, which knows no query column names.
     */
    public static @Nullable Summary summarizeWithViewColumn(
            @Nullable Summary summary,
            RecordMetadata viewMetadata,
            CharSequence addedViewColumnName
    ) {
        if (summary == null || summary.queryColumnNames == null) {
            return null;
        }
        return summarize(summary.queryColumnNames, viewMetadata, addedViewColumnName, null);
    }

    /**
     * Returns what the name mapping that {@code summary} describes leaves out once the view loses the column
     * {@code droppedViewColumnName}: the query columns stay those of the mapping's compile, and the view has the
     * columns of {@code viewMetadata} but the dropped one. Returns null, an unknown mapping, when {@code summary} is
     * null or describes a positional copy, which knows no query column names.
     */
    public static @Nullable Summary summarizeWithoutViewColumn(
            @Nullable Summary summary,
            RecordMetadata viewMetadata,
            CharSequence droppedViewColumnName
    ) {
        if (summary == null || summary.queryColumnNames == null) {
            return null;
        }
        return summarize(summary.queryColumnNames, viewMetadata, null, droppedViewColumnName);
    }

    /**
     * Returns the slot of the view column after the given slot, past the slots that the view's dropped columns keep
     * with a negative type. From slot -1 on, the calls visit the view's columns in their order. The caller knows that
     * the view has a column after the slot.
     */
    static int nextViewColumnIndex(RecordMetadata viewMetadata, int viewColumnIndex) {
        do {
            viewColumnIndex++;
        } while (viewMetadata.getColumnType(viewColumnIndex) < 0);
        return viewColumnIndex;
    }

    private static void checkConvertible(RecordMetadata queryMetadata, int queryColumnIndex, RecordMetadata viewMetadata, int viewColumnIndex) {
        final int fromType = queryMetadata.getColumnType(queryColumnIndex);
        final int toType = viewMetadata.getColumnType(viewColumnIndex);
        if (!RecordToRowCopierUtils.isCopierConvertible(fromType, toType)) {
            // The error describes a view/query schema mismatch, not a SQL token, so it carries no position.
            throw CairoException.nonCritical().put("inconvertible types: ").put(ColumnType.nameOf(fromType))
                    .put(" -> ").put(ColumnType.nameOf(toType))
                    .put(" [from=").put(queryMetadata.getColumnName(queryColumnIndex))
                    .put(", to=").put(viewMetadata.getColumnName(viewColumnIndex)).put(']');
        }
    }

    // True when the name is not null and names the column, without regard to case.
    private static boolean isNamed(@Nullable CharSequence name, CharSequence columnName) {
        return name != null && Chars.equalsIgnoreCase(name, columnName);
    }

    private static boolean isTranslatedSymbolPair(
            RecordMetadata queryMetadata,
            int queryColumnIndex,
            RecordMetadata viewMetadata,
            int viewColumnIndex
    ) {
        return ColumnType.isSymbol(queryMetadata.getColumnType(queryColumnIndex))
                && ColumnType.isSymbol(viewMetadata.getColumnType(viewColumnIndex))
                && queryMetadata.isSymbolTableStatic(queryColumnIndex);
    }

    // Query column i goes to the view column of slot i: the copier positional copy has always used.
    private static RecordToRowCopier newIdentityCopier(
            BytecodeAssembler asm,
            ColumnTypes fromTypes,
            RecordMetadata viewMetadata,
            CairoConfiguration configuration
    ) {
        final EntityColumnFilter entityColumnFilter = new EntityColumnFilter();
        entityColumnFilter.of(fromTypes.getColumnCount());
        return RecordToRowCopierUtils.generateCopier(asm, fromTypes, viewMetadata, entityColumnFilter, configuration);
    }

    // Appends the name to a comma-separated list, which starts on the first name.
    private static StringSink putListed(@Nullable StringSink list, CharSequence name) {
        if (list == null) {
            list = new StringSink();
        } else {
            list.put(',');
        }
        list.put(name);
        return list;
    }

    // The view has the columns of viewMetadata, also addedViewColumnName when not null and not droppedViewColumnName.
    // Names compare without regard to case, as column names do.
    private static Summary summarize(
            ObjList<String> queryColumnNames,
            RecordMetadata viewMetadata,
            @Nullable CharSequence addedViewColumnName,
            @Nullable CharSequence droppedViewColumnName
    ) {
        final LowerCaseCharSequenceHashSet queryColumnNameSet = new LowerCaseCharSequenceHashSet();
        for (int i = 0, n = queryColumnNames.size(); i < n; i++) {
            queryColumnNameSet.add(queryColumnNames.getQuick(i));
        }
        StringSink unmappedViewColumns = null;
        for (int i = 0, n = viewMetadata.getColumnCount(); i < n; i++) {
            // a dropped column keeps its slot with a negative type
            if (viewMetadata.getColumnType(i) > -1) {
                final CharSequence columnName = viewMetadata.getColumnName(i);
                if (!queryColumnNameSet.contains(columnName) && !isNamed(droppedViewColumnName, columnName)) {
                    unmappedViewColumns = putListed(unmappedViewColumns, columnName);
                }
            }
        }
        if (addedViewColumnName != null && !queryColumnNameSet.contains(addedViewColumnName)) {
            unmappedViewColumns = putListed(unmappedViewColumns, addedViewColumnName);
        }
        StringSink ignoredQueryColumns = null;
        for (int i = 0, n = queryColumnNames.size(); i < n; i++) {
            final String columnName = queryColumnNames.getQuick(i);
            if ((viewMetadata.getColumnIndexQuiet(columnName) < 0 || isNamed(droppedViewColumnName, columnName))
                    && !isNamed(addedViewColumnName, columnName)) {
                ignoredQueryColumns = putListed(ignoredQueryColumns, columnName);
            }
        }
        return new Summary(
                unmappedViewColumns != null ? unmappedViewColumns.toString() : "",
                ignoredQueryColumns != null ? ignoredQueryColumns.toString() : "",
                queryColumnNames
        );
    }

    /**
     * What the mapping from a view's query columns to its columns leaves out, as {@code materialized_views()} reports
     * it: the view columns no query column names, which get NULL, and the query columns no view column names, which
     * refresh ignores. Each is a comma-separated list of names, in column order, and empty when there is none. A
     * positional copy leaves nothing out. A name mapping keeps its query's column names, so that a view column
     * change can update it without a compile, see {@link #summarizeWithViewColumn} and
     * {@link #summarizeWithoutViewColumn}.
     */
    public static final class Summary {
        public static final Summary EMPTY = new Summary("", "", null);
        private final String ignoredQueryColumns;
        // the query's column names of a name mapping, in query order; null for a positional copy
        private final @Nullable ObjList<String> queryColumnNames;
        private final String unmappedViewColumns;

        private Summary(String unmappedViewColumns, String ignoredQueryColumns, @Nullable ObjList<String> queryColumnNames) {
            this.unmappedViewColumns = unmappedViewColumns;
            this.ignoredQueryColumns = ignoredQueryColumns;
            this.queryColumnNames = queryColumnNames;
        }

        public String getIgnoredQueryColumns() {
            return ignoredQueryColumns;
        }

        public String getUnmappedViewColumns() {
            return unmappedViewColumns;
        }
    }

    // A row that discards the values, but first runs the value conversions that the writer row performs itself for
    // the looping copier, from text to DECIMAL, GEOHASH, UUID and LONG256, with the writer row's code, see
    // TableWriter.RowImpl and WalWriter.RowImpl. A value that does not convert fails there as it fails in the writer
    // row, and the row records that the failure is its own. Column indexes are writer indexes, as in the writer row.
    private static final class ConversionCheckingRow extends TableWriter.NoOpRow {
        private static final Long256Acceptor NOOP_LONG256_ACCEPTOR = (l0, l1, l2, l3) -> {
        };
        private final Decimal256 decimal256 = new Decimal256();
        private final RecordMetadata metadata;
        private final Uuid uuid = new Uuid();
        private boolean hasConversionFailed;

        private ConversionCheckingRow(RecordMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public void putDecimalChar(int columnIndex, char decimalValue) {
            hasConversionFailed = true;
            WriterRowUtils.putDecimalChar(columnIndex, decimal256, decimalValue, metadata.getColumnType(columnIndex), this);
            hasConversionFailed = false;
        }

        @Override
        public void putDecimalStr(int columnIndex, CharSequence decimalValue) {
            hasConversionFailed = true;
            WriterRowUtils.putDecimalStr(columnIndex, decimal256, decimalValue, metadata.getColumnType(columnIndex), this);
            hasConversionFailed = false;
        }

        @Override
        public void putDecimalVarchar(int columnIndex, Utf8Sequence decimalValue) {
            hasConversionFailed = true;
            WriterRowUtils.putDecimalVarchar(columnIndex, decimal256, decimalValue, metadata.getColumnType(columnIndex), this);
            hasConversionFailed = false;
        }

        @Override
        public void putGeoStr(int columnIndex, CharSequence value) {
            hasConversionFailed = true;
            WriterRowUtils.putGeoStr(columnIndex, value, metadata.getColumnType(columnIndex), this);
            hasConversionFailed = false;
        }

        @Override
        public void putGeoVarchar(int columnIndex, Utf8Sequence value) {
            hasConversionFailed = true;
            WriterRowUtils.putGeoVarchar(columnIndex, value, metadata.getColumnType(columnIndex), this);
            hasConversionFailed = false;
        }

        // The writer row's column memory stores an empty or NULL text as NULL, and decodes any other text from its
        // third character on, past the "0x" prefix, with Long256FromCharSequenceDecoder.
        @Override
        public void putLong256Utf8(int columnIndex, Utf8Sequence hexString) {
            final int size;
            if (hexString != null && (size = hexString.size()) > 0) {
                hasConversionFailed = true;
                Long256FromCharSequenceDecoder.decode(hexString.asAsciiCharSequence(), 2, size, NOOP_LONG256_ACCEPTOR);
                hasConversionFailed = false;
            }
        }

        @Override
        public void putUuid(int columnIndex, CharSequence uuidStr) {
            hasConversionFailed = true;
            SqlUtil.implicitCastStrAsUuid(uuidStr, uuid);
            hasConversionFailed = false;
        }

        @Override
        public void putUuidUtf8(int columnIndex, Utf8Sequence uuidStr) {
            hasConversionFailed = true;
            SqlUtil.implicitCastStrAsUuid(uuidStr, uuid);
            hasConversionFailed = false;
        }
    }

    // Copies the query columns a mapping matched into the view columns, projecting non-identity mappings
    // through SelectedRecord and translating static SYMBOL-to-SYMBOL columns via MatViewSymbolTranslationCache
    // when bound to a cursor and WAL writer.
    private static final class MappedRecordToRowCopier implements RecordToRowCopier {
        private final @Nullable RecordToRowCopier copier;
        private final @Nullable ArrayColumnTypes fromTypes;
        private final @Nullable SelectedRecord projection;
        private final @Nullable IntList queryColumnIndexes;
        private final @Nullable SymbolColumnBinding singleSymbolBinding;
        private final @Nullable ObjList<SymbolColumnBinding> symbolBindings;
        private final @Nullable BitSet symbolViewWriterCols;
        private final @Nullable ListColumnFilter viewColumnFilter;
        private boolean hasAllTransactionTranslate;
        private @Nullable MatViewSymbolTranslationCache translationCache;
        private @Nullable WalWriter walWriter;

        private MappedRecordToRowCopier(
                @Nullable RecordToRowCopier copier,
                @Nullable ArrayColumnTypes fromTypes,
                @Nullable IntList queryColumnIndexes,
                @Nullable ListColumnFilter viewColumnFilter,
                @Nullable ObjList<SymbolColumnBinding> symbolBindings,
                @Nullable BitSet symbolViewWriterCols
        ) {
            this.copier = copier;
            this.fromTypes = fromTypes;
            this.queryColumnIndexes = queryColumnIndexes;
            this.viewColumnFilter = viewColumnFilter;
            this.projection = queryColumnIndexes != null ? new SelectedRecord(queryColumnIndexes) : null;
            this.symbolBindings = symbolBindings;
            this.symbolViewWriterCols = symbolViewWriterCols;
            this.singleSymbolBinding = symbolBindings != null && symbolBindings.size() == 1
                    ? symbolBindings.getQuick(0)
                    : null;
        }

        @Override
        public void copy(SqlExecutionContext context, Record record, TableWriter.Row row) {
            if (copier != null) {
                if (projection != null) {
                    projection.of(record);
                    copier.copy(context, projection, row);
                } else {
                    copier.copy(context, record, row);
                }
            }
            if (singleSymbolBinding != null) {
                copySymbol(singleSymbolBinding, record, row);
            } else if (symbolBindings != null) {
                if (hasAllTransactionTranslate && translationCache != null && translationCache.isTransactionKeysReclaimable()) {
                    synchronized (translationCache.transactionKeysLock) {
                        translationCache.setOwnerUsingTransactionKeys(true);
                        try {
                            for (int i = 0, n = symbolBindings.size(); i < n; i++) {
                                copySymbolTransactionTranslateUnlocked(symbolBindings.getQuick(i), record, row);
                            }
                        } finally {
                            translationCache.setOwnerUsingTransactionKeys(false);
                        }
                    }
                } else {
                    for (int i = 0, n = symbolBindings.size(); i < n; i++) {
                        copySymbol(symbolBindings.getQuick(i), record, row);
                    }
                }
            }
        }

        private void copySymbol(SymbolColumnBinding binding, Record record, TableWriter.Row row) {
            final int mode = binding.mode;
            if (mode == SymbolColumnBinding.MODE_CACHED_TRANSLATE) {
                assert walWriter != null && translationCache != null && binding.baseReader != null
                        && binding.columnCache != null && binding.transactionKeys != null;
                final int baseKey = record.getInt(binding.queryCol);
                if (baseKey == SymbolTable.VALUE_IS_NULL) {
                    walWriter.putSymNull(binding.viewWriterCol);
                } else {
                    assert baseKey >= 0 : "negative symbol key from key-value symbol table: " + baseKey;
                    final long hash = Hash.hashInt64(baseKey);
                    final int viewKey = binding.columnCache.get(baseKey, hash, binding.viewInitialSymCount);
                    if (viewKey >= 0) {
                        binding.columnCache.recordHit();
                        row.putSymIndex(binding.viewWriterCol, viewKey);
                    } else {
                        translationCache.translateAndPutSlow(
                                binding.baseReader,
                                baseKey,
                                hash,
                                walWriter,
                                row,
                                binding.viewWriterCol,
                                binding.viewInitialSymCount,
                                binding.columnCache,
                                binding.transactionKeys,
                                binding.baseValueView
                        );
                    }
                }
            } else if (mode == SymbolColumnBinding.MODE_TRANSACTION_TRANSLATE) {
                assert walWriter != null && translationCache != null && binding.baseReader != null && binding.transactionKeys != null;
                final int baseKey = record.getInt(binding.queryCol);
                if (baseKey == SymbolTable.VALUE_IS_NULL) {
                    walWriter.putSymNull(binding.viewWriterCol);
                } else {
                    assert baseKey >= 0 : "negative symbol key from key-value symbol table: " + baseKey;
                    translationCache.translateAndPut(
                            binding.baseReader,
                            baseKey,
                            walWriter,
                            row,
                            binding.viewWriterCol,
                            binding.transactionKeys,
                            binding.baseValueView
                    );
                }
            } else {
                row.putSym(binding.viewWriterCol, record.getSymA(binding.queryCol));
            }
        }

        private void copySymbolTransactionTranslateUnlocked(SymbolColumnBinding binding, Record record, TableWriter.Row row) {
            assert walWriter != null && translationCache != null && binding.baseReader != null && binding.transactionKeys != null;
            final int baseKey = record.getInt(binding.queryCol);
            if (baseKey == SymbolTable.VALUE_IS_NULL) {
                walWriter.putSymNull(binding.viewWriterCol);
            } else {
                assert baseKey >= 0 : "negative symbol key from key-value symbol table: " + baseKey;
                translationCache.translateAndPutUnlocked(
                        binding.baseReader,
                        baseKey,
                        walWriter,
                        row,
                        binding.viewWriterCol,
                        binding.transactionKeys,
                        binding.baseValueView
                );
            }
        }

        private boolean hasTranslatedSymbols() {
            return symbolBindings != null;
        }

        private void prepareSymbolTranslation(
                RecordCursor cursor,
                WalWriter walWriter,
                MatViewSymbolTranslationCache cache,
                @Nullable MemoryTracker memoryTracker
        ) {
            assert symbolBindings != null && symbolViewWriterCols != null;
            final boolean isCacheEnabled = cache.isEnabled();
            if (!isCacheEnabled && cache.hasColumnCaches()) {
                cache.close();
            }
            try {
                if (isCacheEnabled) {
                    cache.pruneUnusedColumns(symbolViewWriterCols);
                }
                this.walWriter = walWriter;
                this.translationCache = cache;
                boolean isAllTransactionTranslate = true;
                for (int i = 0, n = symbolBindings.size(); i < n; i++) {
                    final SymbolColumnBinding binding = symbolBindings.getQuick(i);
                    binding.reset();
                    SymbolTable sourceSt = null;
                    try {
                        sourceSt = cursor.getSymbolTable(binding.queryCol);
                    } catch (UnsupportedOperationException ignored) {
                        // Cursor does not expose symbol tables; fall back to text copy.
                    }
                    if (sourceSt != null
                            && sourceSt.supportsKeyValueAccess()
                            && sourceSt.getBackingSymbolMapReader() instanceof SymbolMapReaderImpl baseReader) {
                        binding.baseReader = baseReader;
                        binding.transactionKeys = cache.prepareTransactionKeys(
                                binding.viewWriterCol,
                                baseReader,
                                walWriter,
                                memoryTracker
                        );
                        final int initialSymCount = isCacheEnabled
                                ? walWriter.getSymbolCountWatermark(binding.viewWriterCol)
                                : 0;
                        if (initialSymCount > 0) {
                            binding.columnCache = cache.prepareColumn(
                                    binding.viewWriterCol,
                                    baseReader,
                                    walWriter
                            );
                            binding.viewInitialSymCount = initialSymCount;
                            binding.mode = SymbolColumnBinding.MODE_CACHED_TRANSLATE;
                            isAllTransactionTranslate = false;
                        } else {
                            // No committed view keys yet (or caching disabled): resolve symbols from their text and
                            // reuse the keys within the transaction. A caller-owned flyweight reads the text
                            // directly, so that refreshes do not populate base's text cache.
                            binding.mode = SymbolColumnBinding.MODE_TRANSACTION_TRANSLATE;
                        }
                        continue;
                    }
                    isAllTransactionTranslate = false;
                    if (isCacheEnabled) {
                        cache.closeColumn(binding.viewWriterCol);
                    }
                }
                this.hasAllTransactionTranslate = isAllTransactionTranslate;
            } catch (Throwable th) {
                resetSymbolTranslation();
                throw th;
            }
        }

        private void resetSymbolTranslation() {
            assert symbolBindings != null;
            for (int i = 0, n = symbolBindings.size(); i < n; i++) {
                symbolBindings.getQuick(i).reset();
            }
            hasAllTransactionTranslate = false;
            walWriter = null;
            translationCache = null;
        }
    }

    private static final class SymbolColumnBinding {
        private static final int MODE_FALLBACK_TEXT = 0;
        private static final int MODE_TRANSACTION_TRANSLATE = 1;
        private static final int MODE_CACHED_TRANSLATE = 2;

        // A text lookup hashes the value for the writer's symbol map and for the view's dictionary.
        final HashCachingDirectString baseValueView = new HashCachingDirectString();
        final int queryCol;
        final int viewWriterCol;
        @Nullable SymbolMapReaderImpl baseReader;
        @Nullable MatViewSymbolTranslationCache.ColumnCache columnCache;
        int mode;
        @Nullable MatViewSymbolTranslationCache.TransactionKeys transactionKeys;
        int viewInitialSymCount;

        SymbolColumnBinding(int queryCol, int viewWriterCol) {
            this.queryCol = queryCol;
            this.viewWriterCol = viewWriterCol;
        }

        void reset() {
            baseReader = null;
            columnCache = null;
            baseValueView.clear();
            mode = MODE_FALLBACK_TEXT;
            transactionKeys = null;
            viewInitialSymCount = 0;
        }
    }
}
