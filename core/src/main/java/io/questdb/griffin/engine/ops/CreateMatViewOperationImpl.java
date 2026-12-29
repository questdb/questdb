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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.OperationCodes;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.engine.functions.date.TimestampFloorFromOffsetUtcFunctionFactory;
import io.questdb.griffin.engine.functions.date.TimestampFloorFunctionFactory;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.model.CreateTableColumnModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.mp.SCSequence;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.FixedTimeZoneRule;
import io.questdb.std.datetime.TimeZoneRules;
import io.questdb.std.datetime.millitime.Dates;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Create mat view operation relies on implicit create table as select operation.
 * <p>
 * The supported clauses are the following:
 * - index
 * - timestamp
 * - partition by
 * - ttl
 * - in volume
 * <p>
 * Other than that, at the execution phase the query is compiled and optimized
 * and validated. Sampling interval
 * and unit are also parsed at this stage as we want to support GROUP BY timestamp_floor(ts)
 * queries.
 */
public class CreateMatViewOperationImpl implements CreateMatViewOperation {
    // the error of the rule isBaseTimestampColumn() tells for an aggregating view, which ALTER MATERIALIZED VIEW ... AS
    // applies too
    public static final String AGGREGATING_TIMESTAMP_ERROR = "aggregating materialized view timestamp must bucket the base table designated timestamp without transformation";
    // the error of the rule isBaseTimestampColumn() tells for a passthrough view, which ALTER MATERIALIZED VIEW ... AS
    // applies too
    public static final String PASSTHROUGH_TIMESTAMP_ERROR = "passthrough materialized view timestamp must reference the base table designated timestamp without transformation";
    private static final TimeZoneRules UTC_RULES = new FixedTimeZoneRule(0);
    private static final String ZERO_OFFSET = "00:00";
    private final String baseTableName;
    private final int baseTableNamePosition;
    // the names of the query's columns that take the base table's designated timestamp as the view's designated
    // timestamp must, see isBaseTimestampColumn()
    private final LowerCaseCharSequenceHashSet baseTimestampColumnNames = new LowerCaseCharSequenceHashSet();
    // the columns the statement lists for the view, in the list's order, or null without a column list
    private final @Nullable GenericRecordMetadata columnListMetadata;
    private final int columnListPosition;
    // the position of the type of each listed column, in the list's order
    private final @Nullable IntList columnListTypePositions;
    // where each named column of the query's outermost SELECT starts in the statement, keyed by the column's name
    private final LowerCaseCharSequenceIntHashMap columnPositions = new LowerCaseCharSequenceIntHashMap();
    private final ColumnTrace columnTrace = new ColumnTrace();
    private final CairoConfiguration configuration;
    private final LowerCaseCharSequenceObjHashMap<CreateTableColumnModel> createColumnModelMap = new LowerCaseCharSequenceObjHashMap<>();
    // Index definitions the CREATE statement declares. initColumnMetadata() replaces the create-table
    // operation's augmented metadata with each pass's derived columns, which include indexes inherited
    // from the base table, so validateAndUpdateMetadataFromModel() reads the declarations from here.
    private final LowerCaseCharSequenceObjHashMap<TableColumnMetadata> declaredColumnMetadata = new LowerCaseCharSequenceObjHashMap<>();
    // PARTITION BY the CREATE statement declares, or NONE. updateMatViewTablePartitionBy() writes the
    // derived partitioning into the create-table operation, so each pass restores this value first.
    private final int declaredPartitionBy;
    private final int declaredPeriodLength;
    private final char declaredPeriodLengthUnit;
    private final long declaredTimerStartUs;
    private final String declaredTimerTimeZone;
    private final String declaredTimestampColumnName;
    private final int declaredTimestampColumnNamePosition;
    private final boolean deferred;
    private final SamplingGrid grid = new SamplingGrid();
    private final int periodDelay;
    private final char periodDelayUnit;
    private final int refreshType;
    private final String sqlText;
    private final int timerInterval;
    private final char timerUnit;
    private final MatViewDefinition viewDefinition = new MatViewDefinition();
    private int baseTableTimestampType;
    private CreateTableOperationImpl createTableOperation;
    private boolean passthrough;
    private int periodLength;
    private char periodLengthUnit;
    private long samplingInterval;
    private char samplingIntervalUnit;
    private String timeZone;
    private String timeZoneOffset = ZERO_OFFSET;
    private long timerStartUs;
    private String timerTimeZone;

    public CreateMatViewOperationImpl(
            @NotNull CairoConfiguration configuration,
            @NotNull String sqlText,
            @NotNull CreateTableOperationImpl createTableOperation,
            int refreshType,
            boolean deferred,
            @NotNull String baseTableName,
            int baseTableNamePosition,
            int timerInterval,
            char timerUnit,
            long timerStartUs,
            @Nullable String timerTimeZone,
            int periodLength,
            char periodLengthUnit,
            int periodDelay,
            char periodDelayUnit,
            @NotNull LowerCaseCharSequenceIntHashMap columnPositions,
            @Nullable GenericRecordMetadata columnListMetadata,
            int columnListPosition,
            @Nullable IntList columnListTypePositions
    ) {
        this.configuration = configuration;
        this.columnListMetadata = columnListMetadata;
        this.columnListPosition = columnListPosition;
        this.columnListTypePositions = columnListTypePositions;
        this.sqlText = sqlText;
        this.createTableOperation = createTableOperation;
        declaredColumnMetadata.putAll(createTableOperation.getAugmentedColumnMetadata());
        this.declaredPartitionBy = createTableOperation.getPartitionBy();
        this.declaredTimestampColumnName = createTableOperation.getTimestampColumnName();
        this.declaredTimestampColumnNamePosition = createTableOperation.getTimestampColumnNamePosition();
        this.declaredPeriodLength = periodLength;
        this.declaredPeriodLengthUnit = periodLengthUnit;
        this.declaredTimerStartUs = timerStartUs;
        this.declaredTimerTimeZone = timerTimeZone;
        this.refreshType = refreshType;
        this.deferred = deferred;
        this.baseTableName = baseTableName;
        this.baseTableNamePosition = baseTableNamePosition;
        this.timerInterval = timerInterval;
        this.timerUnit = timerUnit;
        this.timerStartUs = timerStartUs;
        this.timerTimeZone = timerTimeZone;
        this.periodLength = periodLength;
        this.periodLengthUnit = periodLengthUnit;
        this.periodDelay = periodDelay;
        this.periodDelayUnit = periodDelayUnit;
        final ObjList<CharSequence> columnNames = columnPositions.keys();
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            final CharSequence columnName = columnNames.getQuick(i);
            this.columnPositions.put(columnName, columnPositions.get(columnName));
        }
    }

    /**
     * The name of the column that CREATE MATERIALIZED VIEW without a TIMESTAMP clause makes the view's designated
     * timestamp in place of the bound query's own, see {@link SamplingGrid#getTimestampColumnName}; null when it takes
     * the query's own.
     */
    public static @Nullable String findTimestampColumnName(@NotNull LogicalPlan root) {
        final SamplingGrid grid = new SamplingGrid();
        return grid.find(root, null) ? grid.getTimestampColumnName() : null;
    }

    /**
     * Puts into {@code indexes}, keyed by column name, the index each column of a passthrough view's bound query
     * inherits from the base table under CREATE MATERIALIZED VIEW without a column list and an INDEX clause, see
     * {@link #inheritBaseSymbolColumnIndex}: a column that passes an indexed SYMBOL column of the base table through, as
     * the first of the view's columns that pass it. The columns of an aggregating view inherit no index.
     */
    public static void inheritBaseSymbolColumnIndexes(
            @NotNull CairoEngine engine,
            @NotNull LogicalPlan root,
            @NotNull TableToken baseTableToken,
            @NotNull TableMetadata baseTableMetadata,
            @NotNull LowerCaseCharSequenceObjHashMap<CreateTableColumnModel> indexes
    ) {
        final ColumnTrace trace = new ColumnTrace();
        final OutputSchema columns = root.getOutput();
        final ObjList<String> passthroughColumnNames = new ObjList<>(baseTableMetadata.getColumnCount());
        collectPassthroughColumnNames(engine, trace, root, baseTableToken, baseTableMetadata, passthroughColumnNames);
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            final String columnName = Chars.toString(columns.getColumnName(i));
            final CreateTableColumnModel columnModel = CreateTableColumnModel.FACTORY.newInstance();
            inheritBaseSymbolColumnIndex(
                    trace.baseColumnIndex(engine, root, columns.getColumnId(i), baseTableToken, baseTableMetadata, false),
                    0,
                    columnModel,
                    columnName,
                    baseTableMetadata,
                    passthroughColumnNames
            );
            if (columnModel.isIndexed()) {
                indexes.put(columnName, columnModel);
            }
        }
    }

    /**
     * Whether column {@code columnId} of a materialized view's bound query takes the designated timestamp of the base
     * table as the view's designated timestamp must: as itself, through aliases, nested selects, joins and set
     * operations, for a passthrough view, and bucketed, through the bucket of SAMPLE BY and the floored timestamp of
     * timestamp_floor() too, for an aggregating view, whose timestamp must also read through the view's grid first,
     * see {@link SamplingGrid#isBucketedByGrid}. Refresh replaces the base table's intervals of that timestamp in the
     * view, or recomputes their buckets, so a view whose designated timestamp is another column, as under
     * TIMESTAMP(ts2), would miss rows while it reports valid. ALTER MATERIALIZED VIEW ... AS applies the rule as
     * CREATE MATERIALIZED VIEW does.
     */
    public static boolean isBaseTimestampColumn(
            @NotNull CairoEngine engine,
            @NotNull LogicalPlan root,
            int columnId,
            @NotNull TableToken baseTableToken,
            @NotNull TableMetadata baseTableMetadata,
            boolean isPassthrough
    ) {
        return isBaseTimestampColumn(engine, new ColumnTrace(), root, columnId, baseTableToken, baseTableMetadata, isPassthrough);
    }

    /**
     * Whether the query reads rows of the base table 1:1 or fewer: plain select levels, filters, a sort and a limit
     * over a scan of that table, with no level that aggregates, joins, deduplicates, picks the latest rows, or sets
     * operands together. A view of anything else holds rows that are not base rows, so EXPIRE ROWS physical cleanup
     * must never run on it. The caller has already established there is no SAMPLE BY or timestamp_floor().
     */
    public static boolean isPassthroughQuery(
            @NotNull CairoEngine engine,
            @NotNull LogicalPlan root,
            @NotNull TableToken baseTableToken
    ) {
        LogicalPlan plan = root;
        while (true) {
            switch (plan) {
                case ScanPlan scan -> {
                    return isBaseTableScan(engine, scan, baseTableToken);
                }
                case ProjectPlan _, FilterPlan _, SortPlan _, LimitPlan _ -> plan = plan.inputAt(0);
                default -> {
                    return false;
                }
            }
        }
    }

    @Override
    public void close() {
        createTableOperation = Misc.free(createTableOperation);
    }

    @Override
    public OperationFuture execute(SqlExecutionContext sqlExecutionContext, @Nullable SCSequence eventSubSeq) throws SqlException {
        try (SqlCompiler compiler = sqlExecutionContext.getCairoEngine().getSqlCompiler()) {
            compiler.execute(this, sqlExecutionContext);
        }
        return getOperationFuture();
    }

    @Override
    public CharSequence getBaseTableName() {
        return baseTableName;
    }

    @Override
    public int getColumnCount() {
        return createTableOperation.getColumnCount();
    }

    @Override
    public @Nullable RecordMetadata getColumnListMetadata() {
        return columnListMetadata;
    }

    @Override
    public CharSequence getColumnName(int columnIndex) {
        return createTableOperation.getColumnName(columnIndex);
    }

    @Override
    public int getColumnType(int columnIndex) {
        return createTableOperation.getColumnType(columnIndex);
    }

    @Override
    public IntList getCoveringColumnIndices(int columnIndex) {
        return createTableOperation.getCoveringColumnIndices(columnIndex);
    }

    @Override
    public CreateTableOperation getCreateTableOperation() {
        return createTableOperation;
    }

    // The row-expiry policy is parsed onto the underlying CreateTableOperation (mirroring TTL).
    // It must be exposed on the TableStructure that CairoEngine.createMatView() hands to the _meta
    // serializer, so delegate here exactly like getTtlHoursOrMonths(); otherwise CREATE MAT VIEW
    // ... EXPIRE ROWS would silently drop the policy at create time.
    @Override
    public long getExpiryCleanupIntervalMicros() {
        return createTableOperation.getExpiryCleanupIntervalMicros();
    }

    @Override
    public String getExpiryPredicate() {
        return createTableOperation.getExpiryPredicate();
    }

    @Override
    public int getIndexBlockCapacity(int columnIndex) {
        return createTableOperation.getIndexBlockCapacity(columnIndex);
    }

    @Override
    public byte getIndexType(int index) {
        return createTableOperation.getIndexType(index);
    }

    @Override
    public MatViewDefinition getMatViewDefinition() {
        return viewDefinition;
    }

    @Override
    public int getMaxUncommittedRows() {
        return createTableOperation.getMaxUncommittedRows();
    }

    @Override
    public long getO3MaxLag() {
        return createTableOperation.getO3MaxLag();
    }

    @Override
    public int getOperationCode() {
        return OperationCodes.CREATE_MAT_VIEW;
    }

    @Override
    public OperationFuture getOperationFuture() {
        return createTableOperation.getOperationFuture();
    }

    @Override
    public int getPartitionBy() {
        return createTableOperation.getPartitionBy();
    }

    @Override
    public int getRefreshType() {
        return refreshType;
    }

    @Override
    public CharSequence getSqlText() {
        return sqlText;
    }

    @Override
    public boolean getSymbolCacheFlag(int index) {
        return createTableOperation.getSymbolCacheFlag(index);
    }

    @Override
    public int getSymbolCapacity(int index) {
        return createTableOperation.getSymbolCapacity(index);
    }

    @Override
    public CharSequence getTableName() {
        return createTableOperation.getTableName();
    }

    @Override
    public int getTableNamePosition() {
        return createTableOperation.getTableNamePosition();
    }

    @Override
    public int getTimestampIndex() {
        return createTableOperation.getTimestampIndex();
    }

    @Override
    public int getTtlHoursOrMonths() {
        return createTableOperation.getTtlHoursOrMonths();
    }

    @Override
    public CharSequence getVolumeAlias() {
        return createTableOperation.getVolumeAlias();
    }

    @Override
    public int getVolumePosition() {
        return createTableOperation.getVolumePosition();
    }

    @Override
    public boolean ignoreIfExists() {
        return createTableOperation.ignoreIfExists();
    }

    @Override
    public void init(TableToken matViewToken) {
        viewDefinition.init(
                refreshType,
                deferred,
                baseTableTimestampType,
                matViewToken,
                createTableOperation.getSelectText(),
                baseTableName,
                samplingInterval,
                samplingIntervalUnit,
                timeZone,
                timeZoneOffset,
                0, // refreshLimitHoursOrMonths can only be set via ALTER
                timerInterval,
                timerUnit,
                timerStartUs,
                timerTimeZone,
                periodLength,
                periodLengthUnit,
                periodDelay,
                periodDelayUnit,
                passthrough
        );
    }

    @Override
    public boolean isDedupKey(int index) {
        return createTableOperation.isDedupKey(index);
    }

    @Override
    public boolean isDeferred() {
        return deferred;
    }

    @Override
    public boolean isCovering(int index) {
        return createTableOperation.isCovering(index);
    }

    @Override
    public boolean isMatView() {
        return true;
    }

    @Override
    public boolean isPassthrough() {
        return passthrough;
    }

    @Override
    public boolean isWalEnabled() {
        assert createTableOperation.isWalEnabled();
        return true;
    }

    @Override
    public void resetDerivedMetadata() {
        baseTimestampColumnNames.clear();
        grid.clear();
        passthrough = false;
        samplingInterval = 0;
        samplingIntervalUnit = 0;
        timeZone = null;
        timeZoneOffset = ZERO_OFFSET;
        periodLength = declaredPeriodLength;
        periodLengthUnit = declaredPeriodLengthUnit;
        timerStartUs = declaredTimerStartUs;
        timerTimeZone = declaredTimerTimeZone;
        createTableOperation.setPartitionBy(declaredPartitionBy);
        createTableOperation.setTimestampColumnName(declaredTimestampColumnName);
        createTableOperation.setTimestampColumnNamePosition(declaredTimestampColumnNamePosition);
    }

    /**
     * This is SQLCompiler side API to set table token after the operation has been executed.
     *
     * @param tableToken table token of the newly created table
     */
    @Override
    public void updateOperationFutureTableToken(TableToken tableToken) {
        createTableOperation.updateOperationFutureTableToken(tableToken);
    }

    @Override
    public void validateAndUpdateMetadataFromPlan(
            @NotNull SqlExecutionContext sqlExecutionContext,
            @NotNull @Transient LogicalPlan root,
            @NotNull @Transient IntList positions
    ) throws SqlException {
        final OutputSchema columns = root.getOutput();
        assert columns.getColumnCount() > 0;
        // We do not know types of columns at this stage.
        // Compiler must put table together using query metadata.
        resetDerivedMetadata();
        if (columnListMetadata != null && declaredTimestampColumnName != null && columns.getColumnIndexQuiet(declaredTimestampColumnName) < 0) {
            // the parser has checked that the column list has the column
            throw SqlException.position(declaredTimestampColumnNamePosition)
                    .put("materialized view query does not produce the designated timestamp column [column=")
                    .put(declaredTimestampColumnName).put(']');
        }
        createTableOperation.initColumnModels(createColumnModelMap, columns, positions, declaredColumnMetadata);
        final String timestamp = createTableOperation.getTimestampColumnName();
        final int selectTextPosition = createTableOperation.getSelectTextPosition();

        final TableToken baseTableToken = sqlExecutionContext.getTableTokenIfExists(baseTableName);
        if (baseTableToken == null) {
            throw SqlException.tableDoesNotExist(baseTableNamePosition, baseTableName);
        }
        if (!baseTableToken.isWal()) {
            throw SqlException.$(baseTableNamePosition, "base table has to be WAL enabled");
        }
        if (baseTableToken.isLiveView()) {
            // A live view is implicitly WAL, so it slips past the isWal() gate above. Reject it for
            // the same reason CREATE LIVE VIEW rejects live-on-live: a mat view refreshes through
            // the apply pipeline that does not support an LV base, and its refresh reads the LV
            // through LiveViewRecordCursorFactory, which unions the un-flushed tier - so it could
            // materialise rows no LV WAL txn covers yet and record a lastRefreshBaseTxn behind them.
            throw SqlException.$(baseTableNamePosition,
                    "live views are not allowed as base tables [name=").put(baseTableName).put(']');
        }

        // Find sampling interval: a SAMPLE BY whose bucket the view selects, or else the timestamp_floor() that
        // spells the view's timestamp, the declared one when there is one.
        grid.find(root, timestamp);
        final GroupingPlan sampleBy = grid.sampleBy;
        final FunctionExpression floor = grid.floor;
        // Vanilla SAMPLE BY.
        if (sampleBy != null && timestamp == null) {
            if (grid.bucketIndex >= 0) {
                createTableOperation.setTimestampColumnName(Chars.toString(columns.getColumnName(grid.bucketIndex)));
                createTableOperation.setTimestampColumnNamePosition(positions.getQuick(grid.bucketIndex));
            }
            if (isDirectTableSampleBy(sampleBy)) {
                // SAMPLE BY buckets a column of the table, which the view must select.
                final String tsName = sampleByTimestampName(sampleBy);
                if (tsName != null && createColumnModelMap.get(tsName) == null && !isTimestampSelected(root, tsName)) {
                    throw SqlException.position(selectTextPosition)
                            .put("TIMESTAMP column does not exist or not present in select list [name=")
                            .put(tsName).put(']');
                }
            }
        }

        // GROUP BY timestamp_floor(ts) (optimized SAMPLE BY).
        if (floor != null && timestamp == null) {
            // The persisted designated-timestamp name is resolved verbatim against factory metadata
            // downstream, and the model map is keyed by the same output names.
            final String tsName = grid.getTimestampColumnName();
            createTableOperation.setTimestampColumnName(tsName);
            createTableOperation.setTimestampColumnNamePosition(floor.getPosition());
            if (createColumnModelMap.get(tsName) == null) {
                throw SqlException.position(selectTextPosition)
                        .put("TIMESTAMP column does not exist or not present in select list [name=")
                        .put(tsName).put(']');
            }
        }

        // No SAMPLE BY and no timestamp_floor(): treat as a non-aggregating "passthrough" view
        // (e.g. SELECT * FROM base) when the query has no aggregates/joins. Such a view copies base
        // rows 1:1; samplingInterval becomes the granularity of refresh ranges (set later in
        // validateAndUpdateMetadataFromSelect), not an aggregation bucket.
        final CairoEngine engine = sqlExecutionContext.getCairoEngine();
        if (sampleBy == null && floor == null) {
            if (isPassthroughQuery(engine, root, baseTableToken)) {
                passthrough = true;
            } else if (timestamp != null) {
                // The designated timestamp column was already confirmed present in the select
                // list above, but the query is not a passthrough view and has neither a SAMPLE BY
                // nor a GROUP BY timestamp_floor(...), so no sampling interval could be inferred.
                // Point the user at the two supported forms instead of claiming the column is missing.
                throw SqlException.position(selectTextPosition)
                        .put("materialized view query requires a sampling interval, use SAMPLE BY or GROUP BY timestamp_floor() [name=")
                        .put(timestamp).put(']');
            } else {
                throw SqlException.$(selectTextPosition, "TIMESTAMP column is not present in select list");
            }
        }

        if (passthrough) {
            if (periodLength != 0) {
                throw SqlException.$(selectTextPosition, "PERIOD is not supported for non-aggregating (passthrough) materialized views");
            }
        } else {
            grid.read(sqlExecutionContext, baseTableToken, selectTextPosition);
            samplingInterval = grid.interval;
            samplingIntervalUnit = grid.unit;
            timeZone = grid.timeZone;
            timeZoneOffset = grid.timeZoneOffset;
        }
        final int intervalPos = grid.intervalPosition;

        try (TableMetadata baseTableMetadata = engine.getTableMetadata(baseTableToken)) {
            if (!passthrough) {
                TimestampSamplerFactory.validateStride(baseTableMetadata.getTimestampType(), samplingInterval, samplingIntervalUnit, selectTextPosition + intervalPos);
            }
            for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
                final int columnId = columns.getColumnId(i);
                if (isBaseTimestampColumn(engine, columnTrace, root, columnId, baseTableToken, baseTableMetadata, passthrough)
                        && (passthrough || grid.isBucketedByGrid(columnId))) {
                    baseTimestampColumnNames.add(Chars.toString(columns.getColumnName(i)));
                }
            }
            // A column list defines its columns' SYMBOL capacity and index, with CREATE TABLE's defaults.
            if (columnListMetadata == null) {
                final ObjList<String> passthroughColumnNames = new ObjList<>(baseTableMetadata.getColumnCount());
                if (passthrough) {
                    collectPassthroughColumnNames(engine, columnTrace, root, baseTableToken, baseTableMetadata, passthroughColumnNames);
                }
                for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
                    if (!readsAggregate(root, columns.getColumnId(i))) {
                        final CharSequence columnName = columns.getColumnName(i);
                        final CreateTableColumnModel columnModel = createColumnModelMap.get(columnName);
                        if (columnModel == null) {
                            throw SqlException.$(0, "missing column [name=").put(columnName).put(']');
                        }
                        final int baseColumnIndex = columnTrace.baseColumnIndex(engine, root, columns.getColumnId(i), baseTableToken, baseTableMetadata, false);
                        copyBaseTableSymbolColumnCapacity(baseColumnIndex, columnModel, baseTableMetadata);
                        if (passthrough) {
                            // A passthrough view (e.g. SELECT * FROM base, as used by EXPIRE ROWS retention
                            // views) copies base rows 1:1, so a pass-through symbol column inherits the base
                            // table's index - otherwise the view silently drops it, forcing full scans for
                            // indexed/LATEST ON reads that could use an index seek. Passthrough-only: an
                            // aggregating view's rows are not base rows, so it never inherits.
                            inheritBaseSymbolColumnIndex(
                                    baseColumnIndex,
                                    positions.getQuick(i),
                                    columnModel,
                                    columnName,
                                    baseTableMetadata,
                                    passthroughColumnNames
                            );
                        }
                    }
                }
            }
        }

        if (columnListMetadata == null) {
            // Don't forget to reset augmented columns in create table op with what we have scraped.
            createTableOperation.initColumnMetadata(createColumnModelMap);
        }

        if (periodLength == -1) {
            // It's PERIOD (SAMPLE BY INTERVAL) which means that we need to align the period to the SAMPLE BY bucket.
            periodLength = CreateMatViewOperation.samplePeriodLength(samplingInterval);
            periodLengthUnit = samplingIntervalUnit;
            assert timerTimeZone == null;
            timerTimeZone = timeZone;
            timerStartUs = CreateMatViewOperation.samplePeriodTimerStartUs(configuration.getMicrosecondClock().getTicks(), periodLength, periodLengthUnit,
                    timeZone, timeZoneOffset, selectTextPosition + intervalPos);
        }
    }

    @Override
    public void validateAndUpdateMetadataFromSelect(
            @NotNull RecordMetadata selectMetadata,
            @NotNull TableReaderMetadata baseTableMetadata,
            int scanDirection
    ) throws SqlException {
        final int selectTextPosition = createTableOperation.getSelectTextPosition();
        grid.checkConstantAlignment(selectTextPosition);
        // SELECT validation
        if (createTableOperation.getTimestampColumnName() == null
                && (selectMetadata.getTimestampIndex() == -1 || scanDirection != RecordCursorFactory.SCAN_DIRECTION_FORWARD)) {
            throw SqlException.position(selectTextPosition)
                    .put("materialized view query is required to have designated timestamp");
        }
        if (columnListMetadata == null) {
            createTableOperation.validateAndUpdateMetadataFromSelect(
                    selectMetadata,
                    scanDirection,
                    configuration.getMaxFileNameLength()
            );
        }
        // Refresh recomputes the base table's intervals of its designated timestamp and replaces them in the view, so
        // the view's designated timestamp must be that timestamp, unchanged for a passthrough view and bucketed for an
        // aggregating view, through aliases and nested selects.
        final String timestampName = createTableOperation.getTimestampColumnName() != null
                ? createTableOperation.getTimestampColumnName()
                : selectMetadata.getColumnName(selectMetadata.getTimestampIndex());
        if (!baseTimestampColumnNames.contains(timestampName)) {
            throw SqlException.$(getTimestampPosition(timestampName), passthrough ? PASSTHROUGH_TIMESTAMP_ERROR : AGGREGATING_TIMESTAMP_ERROR);
        }
        if (columnListMetadata != null) {
            validateColumnList(selectMetadata, timestampName);
            createTableOperation.validateAndUpdateMetadataFromSelect(
                    columnListMetadata,
                    scanDirection,
                    configuration.getMaxFileNameLength()
            );
        }
        if (passthrough) {
            setPassthroughChunkInterval();
        }
        updateMatViewTablePartitionBy(createTableOperation.getTimestampType(), baseTableMetadata.getPartitionBy());
        this.baseTableTimestampType = baseTableMetadata.getTimestampType();
    }

    /**
     * The position of a TIME ZONE or WITH OFFSET value of a SAMPLE BY, or {@code fallback} without one.
     */
    private static int alignmentPosition(@Nullable BoundExpression value, int fallback) {
        return value != null ? value.getPosition() : fallback;
    }

    /**
     * The name of the base table's designated timestamp; null when the table has none.
     */
    private static String baseTimestampName(SqlExecutionContext sqlExecutionContext, TableToken baseTableToken) {
        try (TableMetadata metadata = sqlExecutionContext.getCairoEngine().getTableMetadata(baseTableToken)) {
            final int index = metadata.getTimestampIndex();
            return index < 0 ? null : Chars.toString(metadata.getColumnName(index));
        }
    }

    /**
     * The output column id of the bucket key of the SAMPLE BY {@code sampleBy}; -1 when it has none.
     */
    private static int bucketColumnId(GroupingPlan sampleBy) {
        final int index = sampleBy.getBucketKeyIndex();
        return index < 0 ? -1 : sampleBy.getOutput().getColumnId(index);
    }

    /**
     * The bucket key of the SAMPLE BY {@code sampleBy}; null when it has none.
     */
    private static BoundExpression bucketKey(GroupingPlan sampleBy) {
        final int index = sampleBy.getBucketKeyIndex();
        return index < 0 ? null : sampleBy.getGroupingExpressions().getQuick(index);
    }

    // Fails for a timestamp_floor() call that floors from an origin which a view's grid cannot carry: one other than
    // the epoch, and the epoch where it floors otherwise than the grid, see isEpochOnCalendarGrid().
    private static void checkFloorOrigin(FunctionExpression floor, int selectTextPosition) throws SqlException {
        if (floor.getArgumentCount() > 2 && !isNullOrigin(floor.argumentAt(2))
                && !(isEpochOrigin(floor.argumentAt(2)) && isEpochOnCalendarGrid(floor, selectTextPosition))) {
            throw SqlException.position(selectTextPosition + floor.argumentAt(2).getPosition()).put(floor.getName())
                    .put("() in a materialized view does not support a from origin, use the offset argument");
        }
    }

    private static void checkLiveToken(CairoEngine engine, TableToken token) {
        final TableToken current = engine.getTableTokenIfExists(token.getTableName());
        if (!token.equals(current)) {
            throw staleTokenException(token, current);
        }
    }

    /**
     * Puts into {@code passthroughColumnNames}, at the index of each base table column, the name of the first root
     * column of the passthrough query that passes the base column through, or null when none does.
     */
    private static void collectPassthroughColumnNames(
            CairoEngine engine,
            ColumnTrace trace,
            LogicalPlan root,
            TableToken baseTableToken,
            TableMetadata baseTableMetadata,
            ObjList<String> passthroughColumnNames
    ) {
        final OutputSchema columns = root.getOutput();
        passthroughColumnNames.setPos(baseTableMetadata.getColumnCount());
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            final int baseColumnIndex = trace.baseColumnIndex(engine, root, columns.getColumnId(i), baseTableToken, baseTableMetadata, false);
            if (baseColumnIndex > -1 && passthroughColumnNames.getQuick(baseColumnIndex) == null) {
                passthroughColumnNames.setQuick(baseColumnIndex, Chars.toString(columns.getColumnName(i)));
            }
        }
    }

    private static void copyBaseTableSymbolColumnCapacity(
            int baseColumnIndex,
            @NotNull CreateTableColumnModel columnModel,
            @NotNull TableMetadata baseTableMetadata
    ) {
        if (baseColumnIndex > -1) {
            final TableColumnMetadata baseTableColumnMetadata = baseTableMetadata.getColumnMetadata(baseColumnIndex);
            if (baseTableColumnMetadata.getColumnType() == ColumnType.SYMBOL) {
                columnModel.setSymbolCapacity(baseTableColumnMetadata.getSymbolCapacity());
            }
        }
    }

    /**
     * Whether column {@code id} of {@code plan} copies column {@code sourceId} of {@code source} as a plain column,
     * through the projections and the row-preserving levels between them, whatever order they sort the rows in.
     */
    private static boolean copiesColumn(LogicalPlan plan, int id, LogicalPlan source, int sourceId) {
        while (plan != source) {
            switch (plan) {
                case ProjectPlan project -> {
                    if (!(project.getExpressions().getQuick(project.getOutput().getColumnIndexById(id)) instanceof ColumnExpression column)
                            || column.isCast()) {
                        return false;
                    }
                    id = column.getColumnId();
                }
                case ForwardingPlan _, WindowPlan _ -> {
                }
                default -> {
                    return false;
                }
            }
            plan = plan.inputAt(0);
        }
        return id == sourceId;
    }

    /**
     * The index of the last root column that copies column {@code sourceId} of {@code source}, or -1 when none does;
     * the last, as the binder names a SAMPLE BY bucket after the last alias of the timestamp.
     */
    private static int copyingColumnIndex(LogicalPlan root, LogicalPlan source, int sourceId) {
        final OutputSchema columns = root.getOutput();
        for (int i = columns.getColumnCount() - 1; i >= 0; i--) {
            if (copiesColumn(root, columns.getColumnId(i), source, sourceId)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The first SAMPLE BY, plain select levels down from the root, whose period is spelled as a constant: its
     * cursor, or the aggregate grouped by its bucket; null when there is none. A level that aggregates, joins, reads
     * a table with LATEST ON or is a set operation ends the search, as the outermost aggregate's bucket is the view's
     * grid.
     */
    private static GroupingPlan findSampleBy(LogicalPlan root) {
        LogicalPlan plan = root;
        while (true) {
            switch (plan) {
                case GroupingPlan grouping -> {
                    return grouping.getPeriodToken() != null ? grouping : null;
                }
                case ProjectPlan _, FilterPlan _, SortPlan _, LimitPlan _, DistinctPlan _, WindowPlan _, FillPlan _ ->
                        plan = plan.inputAt(0);
                default -> {
                    return null;
                }
            }
        }
    }

    /**
     * Whether each bucket of the inner bucketing lies within one bucket of the outer one, given their strides, units,
     * time zones and offsets in minutes, from the epoch on, as no designated timestamp precedes it. Sub-day buckets
     * floor on the zone's standard offset, see {@link CommonUtils#floorUtcToLocal}, so they start a whole number of
     * strides from an origin, as do the days of a zone that converts their local start by one offset. A coarser
     * bucketing fits them when its stride is a multiple of theirs and each of its starts lies a whole number of their
     * strides from that origin: a sub-day start by its own origin, and a start of a day or longer by each offset by
     * which its zone converts its local time, see {@link TimeZoneRules#getLocalTimeOffsetGcd}. Days whose offsets vary,
     * weeks, months and years fit only the local starts of the same time zone: days under a multiple of days, weeks,
     * months or years at an offset a whole number of strides apart, weeks under weeks, and months under months and
     * years, at the same offset.
     */
    private static boolean fits(
            long innerStride,
            char innerUnit,
            @Nullable CharSequence innerZone,
            int innerOffset,
            long outerStride,
            char outerUnit,
            @Nullable CharSequence outerZone,
            int outerOffset,
            TimestampDriver driver
    ) {
        final TimeZoneRules innerRules = timeZoneRules(innerZone, driver);
        final TimeZoneRules outerRules = timeZoneRules(outerZone, driver);
        if (innerRules == null || outerRules == null) {
            return false;
        }
        final long innerShift = driver.fromMinutes(innerOffset);
        final long outerShift = driver.fromMinutes(outerOffset);
        final boolean isOuterSubDay = CommonUtils.isSubDayUnit(outerUnit);
        if (CommonUtils.isFixedAlignedUnit(innerUnit)) {
            final long length = driver.from(innerStride, innerUnit);
            if (length <= 0) {
                return false;
            }
            final long outerPeriod = isOuterSubDay || outerUnit == 'd' ? driver.from(outerStride, outerUnit) : driver.fromDays(1);
            final boolean isInnerSubDay = CommonUtils.isSubDayUnit(innerUnit);
            if (isInnerSubDay || innerRules.getLocalTimeOffsetGcd(0, innerShift) == 0) {
                final long origin = innerShift - (isInnerSubDay ? innerRules.getStandardOffset() : innerRules.getOffset(0));
                if (isOuterSubDay) {
                    return outerPeriod % length == 0 && Math.floorMod(outerShift - outerRules.getStandardOffset() - origin, length) == 0;
                }
                return outerPeriod % length == 0
                        && outerRules.getLocalTimeOffsetGcd(0, outerShift) % length == 0
                        && Math.floorMod(outerShift - outerRules.getOffset(0) - origin, length) == 0;
            }
            return !isOuterSubDay
                    && isSameTimeZone(innerZone, innerRules, outerZone, outerRules)
                    && outerPeriod % length == 0
                    && Math.floorMod(outerShift - innerShift, length) == 0;
        }
        if (outerShift != innerShift || !isSameTimeZone(innerZone, innerRules, outerZone, outerRules)) {
            return false;
        }
        if (innerUnit == 'w') {
            return outerUnit == 'w' && outerStride % innerStride == 0;
        }
        return (outerUnit == 'M' || outerUnit == 'y') && (outerUnit == 'y' ? 12 * outerStride : outerStride) % (innerUnit == 'y' ? 12 * innerStride : innerStride) == 0;
    }

    // The position of the offset, 3, or time zone, 4, argument of a timestamp_floor() call, or the fallback without one.
    private static int floorArgumentPosition(FunctionExpression floor, int index, int fallback) {
        return floor.getArgumentCount() == 5 ? floor.argumentAt(index).getPosition() : fallback;
    }

    // The interval of a timestamp_floor() call, a constant by its signature.
    private static CharSequence floorInterval(FunctionExpression floor) {
        return GenericLexer.unquote(((ConstantExpression) floor.argumentAt(0)).getChars());
    }

    // The offset text of a timestamp_floor() call, null without one or for NULL; fails for one that is not a constant.
    private static @Nullable String floorOffset(FunctionExpression floor, int selectTextPosition) throws SqlException {
        return floor.getArgumentCount() == 5 ? timestampFloorArgument(floor, 3, selectTextPosition) : null;
    }

    // The time zone of a timestamp_floor() call, null without one or for NULL; fails for one that is not a constant, and
    // for a timestamp_floor() that floors to the local time of a zone, which a view's grid cannot carry.
    private static @Nullable String floorTimeZone(FunctionExpression floor, int selectTextPosition) throws SqlException {
        if (floor.getArgumentCount() != 5) {
            return null;
        }
        final String zone = timestampFloorArgument(floor, 4, selectTextPosition);
        if (zone != null && TimestampFloorFunctionFactory.NAME.equals(floor.getName())) {
            final TimeZoneRules rules = MicrosTimestampDriver.INSTANCE.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zone);
            if (!rules.hasFixedOffset() || rules.getOffset(0) != 0) {
                throw SqlException.$(selectTextPosition + floor.argumentAt(4).getPosition(),
                        "timestamp_floor() with a time zone floors to local time, use timestamp_floor_utc() in a materialized view");
            }
        }
        return zone;
    }

    /**
     * The id of the column whose timestamp a timestamp_floor call buckets as itself, see {@link #flooredTimestamp}: a
     * column, or a cast of it to its own type, which keeps its values; -1 for any other floored expression.
     */
    private static int flooredColumnId(FunctionExpression floor) {
        return flooredTimestamp(floor) instanceof ColumnExpression column ? column.getColumnId() : -1;
    }

    /**
     * The timestamp that a timestamp_floor call buckets as itself: the argument it floors, or the timestamp under a
     * DATE cast of it at a grid no finer than a millisecond, which keeps the timestamp's buckets; null when the floor
     * returns another type than the timestamp's, or floors a DATE cast at a finer grid or at an interval that is not a
     * constant.
     */
    private static @Nullable BoundExpression flooredTimestamp(FunctionExpression floor) {
        BoundExpression floored = floor.argumentAt(1);
        if (floored instanceof FunctionExpression cast && SqlKeywords.isCastKeyword(cast.getName()) && floored.getDataType() == ColumnType.DATE) {
            if (!(floor.argumentAt(0) instanceof ConstantExpression interval) || isSubMillisecondUnit(interval)) {
                return null;
            }
            floored = cast.argumentAt(0);
        }
        return floored.getDataType() == floor.getDataType() ? floored : null;
    }

    // Whether scan reads baseTableToken. When the two tokens differ, rejects tokens that cannot both be live at once
    // (same case-insensitive name or same directory) before checking both against the engine's live table registry, so
    // a concurrent rename between the two lookups cannot hide staleness. Throws TableReferenceOutOfDateException if
    // either has been dropped, renamed, or replaced since it was resolved, so the caller compiles the statement again.
    private static boolean isBaseTableScan(CairoEngine engine, ScanPlan scan, TableToken baseTableToken) {
        final TableToken scanToken = scan.getTableToken();
        if (scanToken.equals(baseTableToken)) {
            return true;
        }
        if (Chars.equalsIgnoreCase(scanToken.getTableName(), baseTableToken.getTableName())
                || scanToken.getDirName().equals(baseTableToken.getDirName())) {
            throw staleTokenException(baseTableToken, scanToken);
        }
        checkLiveToken(engine, baseTableToken);
        checkLiveToken(engine, scanToken);
        return false;
    }

    private static boolean isBaseTimestampColumn(
            CairoEngine engine,
            ColumnTrace trace,
            LogicalPlan root,
            int columnId,
            TableToken baseTableToken,
            TableMetadata baseTableMetadata,
            boolean isPassthrough
    ) {
        final int baseColumnIndex = trace.baseColumnIndex(engine, root, columnId, baseTableToken, baseTableMetadata, !isPassthrough);
        return baseColumnIndex > -1 && baseColumnIndex == baseTableMetadata.getTimestampIndex();
    }

    /**
     * Whether the SAMPLE BY buckets a table directly, rather than a joined source or a sub-query.
     */
    private static boolean isDirectTableSampleBy(GroupingPlan sampleBy) {
        LogicalPlan input = sampleBy.getChild();
        while (input instanceof FilterPlan || input instanceof LatestByPlan) {
            input = input.inputAt(0);
        }
        return input instanceof ScanPlan;
    }

    /**
     * Whether the timestamp_floor() call floors every designated timestamp, none of which precedes the epoch, from the
     * epoch as it floors without a from origin, on the calendar grid that the view refreshes by. An offset other than
     * zero anchors both at the epoch shifted by the offset. Without one, the epoch starts weeks on its Thursday rather
     * than on the calendar's Monday, and floors each local time before it to itself, which a time zone behind UTC
     * reads for the first instants after the epoch.
     */
    private static boolean isEpochOnCalendarGrid(FunctionExpression floor, int selectTextPosition) throws SqlException {
        final String offset = floorOffset(floor, selectTextPosition);
        final long minutes = offset != null ? Dates.parseOffset(offset) : 0;
        assert minutes != Numbers.LONG_NULL : "the binder refuses an invalid offset";
        if (Numbers.decodeLowInt(minutes) != 0) {
            return true;
        }
        final CharSequence interval = floorInterval(floor);
        final char unit = interval.charAt(TimestampSamplerFactory.periodUnitIndex(interval));
        if (unit == 'w') {
            return false;
        }
        final String zone = floor.getArgumentCount() == 5 ? timestampFloorArgument(floor, 4, selectTextPosition) : null;
        final TimeZoneRules rules = timeZoneRules(zone, ColumnType.getTimestampDriver(floor.getDataType()));
        assert rules != null : "the binder refuses an invalid time zone";
        return CommonUtils.floorUtcToLocal(rules, 0, unit) >= 0;
    }

    /**
     * Whether a timestamp_floor() from argument is the epoch.
     */
    private static boolean isEpochOrigin(BoundExpression from) {
        return from instanceof ConstantExpression origin
                && ColumnType.isTimestamp(origin.getDataType())
                && origin.getLongValue() == 0;
    }

    /**
     * Whether a timestamp_floor() from argument is NULL, which floors on the calendar grid.
     */
    private static boolean isNullOrigin(BoundExpression from) {
        return from instanceof ConstantExpression origin
                && (ColumnType.isNull(origin.getDataType())
                || ColumnType.isTimestamp(origin.getDataType()) && origin.getLongValue() == Numbers.LONG_NULL);
    }

    /**
     * Whether two time zones convert local times alike from the epoch on: the same name, or one offset that each of
     * them keeps, which UTC, standing for a null zone, does.
     */
    private static boolean isSameTimeZone(@Nullable CharSequence zone, TimeZoneRules rules, @Nullable CharSequence other, TimeZoneRules otherRules) {
        return zone != null && other != null && Chars.equalsIgnoreCase(zone, other)
                || rules.getLocalTimeOffsetGcd(0, 0) == 0 && otherRules.getLocalTimeOffsetGcd(0, 0) == 0 && rules.getOffset(0) == otherRules.getOffset(0);
    }

    /**
     * Whether the constant timestamp_floor interval steps by microseconds or nanoseconds, finer than a DATE holds.
     */
    private static boolean isSubMillisecondUnit(ConstantExpression interval) {
        final CharSequence text = GenericLexer.unquote(interval.getChars());
        final int unitIndex = TimestampSamplerFactory.periodUnitIndex(text);
        if (unitIndex < 0) {
            return false;
        }
        final char unit = text.charAt(unitIndex);
        return unit == 'U' || unit == 'n';
    }

    private static boolean isTimestampFloor(BoundExpression expression) {
        return expression instanceof FunctionExpression call
                && (TimestampFloorFunctionFactory.NAME.equals(call.getName()) || TimestampFloorFromOffsetUtcFunctionFactory.NAME.equals(call.getName()));
    }

    /**
     * The plan the next plain select level down from {@code plan} starts at; null below a level that is not plain:
     * a table, a join, a LATEST ON, an explicit GROUP BY, a SAMPLE BY or a set operation.
     */
    private static LogicalPlan nextLevel(LogicalPlan plan) {
        return switch (plan) {
            case ProjectPlan _, FilterPlan _, SortPlan _, LimitPlan _, DistinctPlan _, WindowPlan _, FillPlan _ ->
                    plan.inputAt(0);
            case AggregatePlan aggregate ->
                    aggregate.hasExplicitGrouping() || aggregate.getBucketKeyIndex() >= 0 ? null : aggregate.getChild();
            default -> null;
        };
    }

    /**
     * The id of the column the expression reads as itself; -1 for any other expression.
     */
    private static int readColumnId(BoundExpression expression) {
        return expression instanceof ColumnExpression column && !column.isCast() ? column.getColumnId() : -1;
    }

    /**
     * Whether the expression, over {@code input}, reads an aggregate: directly, or through the plain select levels
     * beneath it.
     */
    private static boolean readsAggregate(LogicalPlan input, BoundExpression expression) {
        if (expression instanceof ColumnExpression column) {
            return input.getOutput().getColumnIndexById(column.getColumnId()) >= 0 && readsAggregate(input, column.getColumnId());
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (readsAggregate(input, call.argumentAt(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether column {@code id} of {@code plan} is an aggregate, or computes over one through the plain select
     * levels beneath; a key of an explicit GROUP BY counts as none, as it does in its select model.
     */
    private static boolean readsAggregate(LogicalPlan plan, int id) {
        while (true) {
            switch (plan) {
                case ProjectPlan project -> {
                    final BoundExpression expression = project.getExpressions().getQuick(project.getOutput().getColumnIndexById(id));
                    if (!(expression instanceof ColumnExpression column)) {
                        return readsAggregate(project.getChild(), expression);
                    }
                    id = column.getColumnId();
                    plan = project.getChild();
                }
                case GroupingPlan grouping -> {
                    final int index = grouping.getOutput().getColumnIndexById(id);
                    if (index >= grouping.getGroupingExpressions().size()) {
                        return true;
                    }
                    if (grouping.hasExplicitGrouping()) {
                        return false;
                    }
                    final BoundExpression key = grouping.getGroupingExpressions().getQuick(index);
                    if (!(key instanceof ColumnExpression column)) {
                        return readsAggregate(grouping.getChild(), key);
                    }
                    id = column.getColumnId();
                    plan = grouping.getChild();
                }
                case SetOperationPlan operation -> {
                    id = operation.getLeft().getOutput().getColumnId(operation.getOutput().getColumnIndexById(id));
                    plan = operation.getLeft();
                }
                default -> {
                    LogicalPlan next = null;
                    for (int i = 0, n = plan.inputCount(); i < n && next == null; i++) {
                        final LogicalPlan input = plan.inputAt(i);
                        if (input != null && input.getOutput().getColumnIndexById(id) >= 0) {
                            next = input;
                        }
                    }
                    if (next == null) {
                        return false;
                    }
                    plan = next;
                }
            }
        }
    }

    private static TableReferenceOutOfDateException staleTokenException(TableToken token, @Nullable TableToken current) {
        if (current != null && current.getTableId() != token.getTableId()) {
            return TableReferenceOutOfDateException.ofReplacedTable(token, token.getTableId(), current.getTableId());
        }
        return TableReferenceOutOfDateException.of(token);
    }

    /**
     * The text of the constant offset or time zone argument {@code index} of a timestamp_floor call; null for NULL.
     */
    private static String timestampFloorArgument(FunctionExpression floor, int index, int selectTextPosition) throws SqlException {
        if (!(floor.argumentAt(index) instanceof ConstantExpression constant)) {
            throw SqlException.position(selectTextPosition + floor.argumentAt(index).getPosition()).put(floor.getName())
                    .put("() in a materialized view requires a constant offset and time zone");
        }
        return Chars.toString(constant.getChars());
    }

    /**
     * The rules of the time zone, or of UTC, which null stands for; null for a name that is not a time zone.
     */
    private static TimeZoneRules timeZoneRules(@Nullable CharSequence zone, TimestampDriver driver) {
        if (zone == null) {
            return UTC_RULES;
        }
        try {
            return driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zone);
        } catch (CairoException e) {
            return null;
        }
    }

    /**
     * Inherits the base table's SYMBOL index (type, value block capacity, and available covering columns) into
     * {@code columnModel} when the output column copies an indexed SYMBOL column of the base table. An index the
     * CREATE statement declared explicitly is kept as-is.
     */
    private static void inheritBaseSymbolColumnIndex(
            int columnIndex,
            int position,
            @NotNull CreateTableColumnModel columnModel,
            @NotNull CharSequence outputColumnName,
            @NotNull TableMetadata baseTableMetadata,
            @NotNull ObjList<String> passthroughColumnNames
    ) {
        if (columnIndex < 0
                || columnModel.isIndexed()
                || !ColumnType.isSymbol(baseTableMetadata.getColumnType(columnIndex))
                || !baseTableMetadata.isColumnIndexed(columnIndex)) {
            return;
        }
        // One index per indexed base column, on the output column that passthroughColumnNames holds for it.
        // A view may project the same base column more than once (SELECT k, k AS k2 ...), and the index
        // belongs to the first of those projections. A covering list resolves its column names through the
        // same map, so both halves of an inherited index describe one projection.
        if (!Chars.equalsNc(outputColumnName, passthroughColumnNames.getQuick(columnIndex))) {
            return;
        }

        final TableColumnMetadata baseColumnMetadata = baseTableMetadata.getColumnMetadata(columnIndex);
        columnModel.setIndexType(
                baseColumnMetadata.getIndexType(),
                position,
                baseTableMetadata.getIndexValueBlockCapacity(columnIndex)
        );
        final IntList coveringColumnWriterIndices = baseColumnMetadata.getCoveringColumnIndices();
        if (coveringColumnWriterIndices != null) {
            for (int i = 0, n = coveringColumnWriterIndices.size(); i < n; i++) {
                final int coveringColumnIndex = resolveDenseColumnIndex(
                        baseTableMetadata,
                        coveringColumnWriterIndices.getQuick(i)
                );
                if (coveringColumnIndex > -1) {
                    final String coveringOutputColumnName = passthroughColumnNames.getQuick(coveringColumnIndex);
                    if (coveringOutputColumnName != null) {
                        columnModel.addCoveringColumnName(coveringOutputColumnName, position);
                    }
                }
            }
        }
    }

    private static int resolveDenseColumnIndex(TableMetadata metadata, int writerIndex) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getWriterIndex(i) == writerIndex) {
                return i;
            }
        }
        return -1;
    }

    private void setPassthroughChunkInterval() {
        // Refresh range granularity for a passthrough view. It is not an aggregation bucket: incremental
        // refresh rounds the timestamp ranges the new base transactions touched out to this granularity
        // and replaces each rounded range in the view. At one microsecond the rounded range matches the
        // touched range to the microsecond, so a refresh rewrites only the view rows inside it. The
        // rows-per-query estimate sizes each query step, independently of this granularity.
        samplingInterval = 1;
        samplingIntervalUnit = 'U';
    }

    /**
     * Where the view's designated timestamp is named in the statement: at TIMESTAMP(...) after the query, or at the
     * query's column as the parser saw it. A column that only a wildcard of the outermost SELECT carries falls back to
     * its column in the bound query, which may be the column a nested SELECT names.
     */
    private int getTimestampPosition(CharSequence timestampName) {
        if (declaredTimestampColumnName != null) {
            return declaredTimestampColumnNamePosition;
        }
        final int index = columnPositions.keyIndex(timestampName);
        if (index < 0) {
            return columnPositions.valueAt(index);
        }
        return createTableOperation.getSelectTextPosition() + createColumnModelMap.get(timestampName).getColumnNamePos();
    }

    /**
     * Whether a column of the root reads, as a plain column, a table column named {@code timestampName}.
     */
    private boolean isTimestampSelected(LogicalPlan root, CharSequence timestampName) {
        final OutputSchema columns = root.getOutput();
        for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
            final ScanPlan scan = columnTrace.of(root, columns.getColumnId(i), null, false);
            if (scan != null && Chars.equalsIgnoreCase(scan.getOutput().getColumnName(columnTrace.scanColumnIndex(scan)), timestampName)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The name of the table column that the SAMPLE BY {@code sampleBy}, directly over a table, buckets; null when it
     * buckets a computed column.
     */
    private @Nullable String sampleByTimestampName(GroupingPlan sampleBy) {
        final ScanPlan scan = columnTrace.of(sampleBy.getChild(), sampleBy.getTimestampColumnId(), null, false);
        return scan != null ? Chars.toString(scan.getOutput().getColumnName(columnTrace.scanColumnIndex(scan))) : null;
    }

    private void updateMatViewTablePartitionBy(int timestampType, int basePartitionBy) throws SqlException {
        // Check if PARTITION BY wasn't specified in SQL, so that we need
        // to assign it based on the sampling interval.
        if (createTableOperation.getPartitionBy() == PartitionBy.NONE) {
            if (passthrough) {
                // Mirror the base table's partitioning so refresh REPLACE_RANGE and expiry DROP/REPLACE
                // align to base partitions and per-partition row counts match the base.
                final int viewPartitionBy = basePartitionBy != PartitionBy.NONE ? basePartitionBy : PartitionBy.DAY;
                createTableOperation.setPartitionBy(viewPartitionBy);
                final int ttlHoursOrMonths = createTableOperation.getTtlHoursOrMonths();
                if (ttlHoursOrMonths != 0) {
                    PartitionBy.validateTtlGranularity(viewPartitionBy, ttlHoursOrMonths, createTableOperation.getTtlPosition());
                }
                return;
            }
            TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
            final TimestampSampler timestampSampler = TimestampSamplerFactory.getInstance(
                    timestampDriver,
                    samplingInterval,
                    samplingIntervalUnit,
                    0
            );
            final long approxBucket = timestampSampler.getApproxBucketSize();
            final int partitionBy = approxBucket > timestampDriver.fromHours(1) ? PartitionBy.YEAR
                    : approxBucket > timestampDriver.fromMinutes(1) ? PartitionBy.MONTH
                      : PartitionBy.DAY;
            createTableOperation.setPartitionBy(partitionBy);
            final int ttlHoursOrMonths = createTableOperation.getTtlHoursOrMonths();
            if (ttlHoursOrMonths != 0) {
                // Don't forget to validate TTL against PARTITION BY. Negative values are
                // months-based TTL; validateTtlGranularity handles both signs.
                PartitionBy.validateTtlGranularity(partitionBy, ttlHoursOrMonths, createTableOperation.getTtlPosition());
            }
        }
    }

    /**
     * The checks refresh makes when it fills the listed columns from the query's columns by name, see
     * {@link io.questdb.cairo.mv.MatViewColumnMapping}: the view's designated timestamp is listed, with the query's
     * type, and each listed column the query produces takes the query column's type through the record copier. A
     * listed column the query does not produce stays NULL, and a query column the list lacks is ignored. Each error
     * points at the listed column's type.
     */
    private void validateColumnList(RecordMetadata selectMetadata, CharSequence timestampName) throws SqlException {
        assert columnListMetadata != null && columnListTypePositions != null;
        final int listedTimestampIndex = columnListMetadata.getColumnIndexQuiet(timestampName);
        if (listedTimestampIndex < 0) {
            // nothing in the list is wrong by itself, so the error points at the list
            throw SqlException.position(columnListPosition)
                    .put("column list must include the designated timestamp column [column=")
                    .put(timestampName).put(']');
        }
        final int queryTimestampIndex = selectMetadata.getColumnIndexQuiet(timestampName);
        assert queryTimestampIndex > -1;
        final int listedTimestampType = columnListMetadata.getColumnType(listedTimestampIndex);
        final int queryTimestampType = selectMetadata.getColumnType(queryTimestampIndex);
        if (listedTimestampType != queryTimestampType) {
            // the error refresh gives
            throw SqlException.position(columnListTypePositions.getQuick(listedTimestampIndex))
                    .put("timestamp type mismatch between materialized view and query [view=")
                    .put(ColumnType.nameOf(listedTimestampType))
                    .put(", query=")
                    .put(ColumnType.nameOf(queryTimestampType))
                    .put(']');
        }
        for (int i = 0, n = columnListMetadata.getColumnCount(); i < n; i++) {
            final int queryColumnIndex = selectMetadata.getColumnIndexQuiet(columnListMetadata.getColumnName(i));
            if (queryColumnIndex > -1) {
                final int queryColumnType = selectMetadata.getColumnType(queryColumnIndex);
                final int columnType = columnListMetadata.getColumnType(i);
                if (!RecordToRowCopierUtils.isCopierConvertible(queryColumnType, columnType)) {
                    // the error refresh gives the same pair, see MatViewColumnMapping
                    throw SqlException.position(columnListTypePositions.getQuick(i))
                            .put("inconvertible types: ")
                            .put(ColumnType.nameOf(queryColumnType)).put(" -> ").put(ColumnType.nameOf(columnType))
                            .put(" [from=").put(selectMetadata.getColumnName(queryColumnIndex))
                            .put(", to=").put(columnListMetadata.getColumnName(i)).put(']');
                }
            }
        }
        columnListMetadata.setTimestampIndex(listedTimestampIndex);
    }

    /**
     * Traces a column of a plan down to the column of a table scan that it reads as itself, see {@link #of}.
     */
    private static final class ColumnTrace {
        // the id of the scan column the last trace reached
        private int scanColumnId;

        /**
         * The base table column that column {@code columnId} of {@code root} reads as itself, see {@link #of}; -1
         * when it reads none.
         */
        int baseColumnIndex(
                CairoEngine engine,
                LogicalPlan root,
                int columnId,
                TableToken baseTableToken,
                TableMetadata baseTableMetadata,
                boolean isFloorFollowed
        ) {
            final ScanPlan scan = of(root, columnId, null, isFloorFollowed);
            if (scan == null || !isBaseTableScan(engine, scan, baseTableToken)) {
                return -1;
            }
            return baseTableMetadata.getColumnIndexQuiet(scan.getOutput().getColumnName(scanColumnIndex(scan)));
        }

        /**
         * The scan whose column, left in {@link #scanColumnId}, column {@code id} of {@code plan} reads as a plain
         * column: through projections and grouping keys that copy it, the SAMPLE BY bucket key that floors the
         * timestamp, joins and set operations (the right branch first), and, with {@code isFloorFollowed}, the floored
         * timestamp of each timestamp_floor() call of a projection or a grouping key on the way, see
         * {@link #flooredTimestamp}, as an aggregating view's buckets read it; null when a computation, a
         * timestamp_floor() call without {@code isFloorFollowed} included, defines the column. Each SAMPLE BY whose
         * bucket the column reads through, and each timestamp_floor() call it follows, goes to {@code nested} in the
         * order the trace meets them, unless it is null.
         */
        ScanPlan of(LogicalPlan plan, int id, @Nullable NestedBucketings nested, boolean isFloorFollowed) {
            while (true) {
                switch (plan) {
                    case ScanPlan scan -> {
                        scanColumnId = id;
                        return scan;
                    }
                    case ProjectPlan project -> {
                        final BoundExpression expression = project.getExpressions().getQuick(project.getOutput().getColumnIndexById(id));
                        id = isFloorFollowed && isTimestampFloor(expression)
                                ? followedFloorColumnId((FunctionExpression) expression, nested)
                                : readColumnId(expression);
                        if (id < 0) {
                            return null;
                        }
                        plan = project.getChild();
                    }
                    case GroupingPlan grouping -> {
                        final int index = grouping.getOutput().getColumnIndexById(id);
                        if (index >= grouping.getGroupingExpressions().size()) {
                            return null;
                        }
                        if (id == bucketColumnId(grouping)) {
                            if (nested != null) {
                                nested.addSampleBy(grouping);
                            }
                            id = grouping.getTimestampColumnId();
                        } else {
                            final BoundExpression key = grouping.getGroupingExpressions().getQuick(index);
                            id = isFloorFollowed && isTimestampFloor(key)
                                    ? followedFloorColumnId((FunctionExpression) key, nested)
                                    : readColumnId(key);
                            if (id < 0) {
                                return null;
                            }
                        }
                        plan = grouping.getChild();
                    }
                    case SetOperationPlan operation -> {
                        final int index = operation.getOutput().getColumnIndexById(id);
                        final int nestedCount = nested != null ? nested.size() : 0;
                        final ScanPlan right = of(operation.getRight(), operation.getRight().getOutput().getColumnId(index), nested, isFloorFollowed);
                        if (right != null) {
                            return right;
                        }
                        // the left branch is the one the column reads through
                        if (nested != null) {
                            nested.truncate(nestedCount);
                        }
                        id = operation.getLeft().getOutput().getColumnId(index);
                        plan = operation.getLeft();
                    }
                    default -> {
                        LogicalPlan next = null;
                        for (int i = 0, n = plan.inputCount(); i < n && next == null; i++) {
                            final LogicalPlan input = plan.inputAt(i);
                            if (input != null && input.getOutput().getColumnIndexById(id) >= 0) {
                                next = input;
                            }
                        }
                        if (next == null) {
                            return null;
                        }
                        plan = next;
                    }
                }
            }
        }

        /**
         * The index, in {@code scan}, of the column the last trace that reached the scan ended at.
         */
        int scanColumnIndex(ScanPlan scan) {
            return scan.getOutput().getColumnIndexById(scanColumnId);
        }

        private static int followedFloorColumnId(FunctionExpression floor, @Nullable NestedBucketings nested) {
            if (nested != null) {
                nested.addFloor(floor);
            }
            return flooredColumnId(floor);
        }
    }

    /**
     * The bucketings below a view's grid that its timestamp reads through, in the order a {@link ColumnTrace} meets
     * them: at each index, a nested SAMPLE BY or a timestamp_floor() call.
     */
    private static final class NestedBucketings implements Mutable {
        // at each index, the timestamp_floor() call, or null for a SAMPLE BY
        private final ObjList<FunctionExpression> floors = new ObjList<>();
        // at each index, the SAMPLE BY, or null for a timestamp_floor() call
        private final ObjList<GroupingPlan> sampleBys = new ObjList<>();

        @Override
        public void clear() {
            floors.clear();
            sampleBys.clear();
        }

        void addFloor(FunctionExpression floor) {
            floors.add(floor);
            sampleBys.add(null);
        }

        void addSampleBy(GroupingPlan sampleBy) {
            floors.add(null);
            sampleBys.add(sampleBy);
        }

        @Nullable
        FunctionExpression floorAt(int index) {
            return floors.getQuick(index);
        }

        @Nullable
        GroupingPlan sampleByAt(int index) {
            return sampleBys.getQuick(index);
        }

        int size() {
            return floors.size();
        }

        void truncate(int size) {
            floors.setPos(size);
            sampleBys.setPos(size);
        }
    }

    /**
     * The bucket grid of a materialized view's bound query, which CREATE MATERIALIZED VIEW stores in the view's
     * definition and ALTER MATERIALIZED VIEW ... AS must keep: the SAMPLE BY whose bucket the query selects, or else
     * the timestamp_floor() that spells a column of the query, with its interval, time zone and offset, fitted to the
     * nested SAMPLE BYs and timestamp_floor() calls the view's timestamp reads through. A passthrough query has none. {@link #find} finds the grid,
     * and {@link #read} reads it. Positions count from the start of the query's text.
     */
    public static final class SamplingGrid {
        private final NestedBucketings nestedBucketings = new NestedBucketings();
        private final ColumnTrace trace = new ColumnTrace();
        // the index of the last root column that copies the bucket of the SAMPLE BY, or -1
        private int bucketIndex = -1;
        private FunctionExpression floor;
        private int floorIndex;
        // the plan whose columns the arguments of the floor read
        private LogicalPlan floorInput;
        private ProjectPlan floorLevel;
        private long interval;
        private int intervalPosition;
        // the position of the first TIME ZONE or WITH OFFSET that is not a constant, or -1, see sampleByAlignmentText()
        private int nonConstantAlignmentPosition = -1;
        private LogicalPlan root;
        private GroupingPlan sampleBy;
        private String timeZone;
        private String timeZoneOffset = ZERO_OFFSET;
        private int timeZoneOffsetPosition;
        private int timeZonePosition;
        private char unit;

        /**
         * Fails unless the grid {@link #read} read {@link #hasConstantAlignment() has a constant alignment}, at the
         * first TIME ZONE or WITH OFFSET that is not a constant.
         *
         * @param selectTextPosition the position of the query's text in the statement
         */
        public void checkConstantAlignment(int selectTextPosition) throws SqlException {
            if (nonConstantAlignmentPosition > -1) {
                throw SqlException.position(selectTextPosition + nonConstantAlignmentPosition)
                        .put("SAMPLE BY in a materialized view requires a constant offset and time zone");
            }
        }

        public void clear() {
            nestedBucketings.clear();
            bucketIndex = -1;
            floor = null;
            floorIndex = 0;
            floorInput = null;
            floorLevel = null;
            interval = 0;
            intervalPosition = 0;
            nonConstantAlignmentPosition = -1;
            root = null;
            sampleBy = null;
            timeZone = null;
            timeZoneOffset = ZERO_OFFSET;
            timeZoneOffsetPosition = 0;
            timeZonePosition = 0;
            unit = 0;
        }

        /**
         * Finds the grid of the query whose bound plan {@code root} is, without reading it: the first SAMPLE BY, plain
         * select levels down from the root, whose bucket a root column copies, or else the first timestamp_floor() that
         * spells a visible column of such a level, unless it is the key of a SAMPLE BY whose bucket no root column
         * copies. A refresh recomputes the view's rows by the buckets of its designated timestamp, so with
         * {@code timestampName}, the root column that is to be that timestamp, a bucket or a timestamp_floor() that the
         * column copies comes first; the view's timestamp must read through the grid, see {@link #isBucketedByGrid}.
         * Returns false when the query has neither.
         *
         * @param timestampName the view's designated timestamp when the statement names it, or null to find the grid
         *                      that names it, see {@link #getTimestampColumnName}
         */
        public boolean find(LogicalPlan root, @Nullable CharSequence timestampName) {
            final int timestampIndex = timestampName != null ? root.getOutput().getColumnIndexQuiet(timestampName) : -1;
            return timestampIndex > -1 && find(root, timestampIndex) || find(root, -1);
        }

        public long getInterval() {
            return interval;
        }

        public int getIntervalPosition() {
            return intervalPosition;
        }

        /**
         * The name of the column that CREATE MATERIALIZED VIEW without a TIMESTAMP clause makes the view's designated
         * timestamp in place of the query's own: the root column that copies the SAMPLE BY bucket, or else the column
         * the timestamp_floor() spells; null when the query takes its own, or has no grid.
         */
        public @Nullable String getTimestampColumnName() {
            if (sampleBy != null) {
                return bucketIndex >= 0 ? Chars.toString(root.getOutput().getColumnName(bucketIndex)) : null;
            }
            return floor != null ? Chars.toString(floorLevel.getOutput().getColumnName(floorIndex)) : null;
        }

        public @Nullable String getTimeZone() {
            return timeZone;
        }

        public String getTimeZoneOffset() {
            return timeZoneOffset;
        }

        public int getTimeZoneOffsetPosition() {
            return timeZoneOffsetPosition;
        }

        public int getTimeZonePosition() {
            return timeZonePosition;
        }

        public char getUnit() {
            return unit;
        }

        /**
         * Returns false when a TIME ZONE or WITH OFFSET of the grid, or of a nested SAMPLE BY it fits, is not a
         * constant, once {@link #read} read the grid: its time zone and offset are then unknown.
         */
        public boolean hasConstantAlignment() {
            return nonConstantAlignmentPosition < 0;
        }

        /**
         * Whether column {@code columnId} of the root reads through the grid {@link #find} found before any other
         * bucketing, see {@link ColumnTrace#of}. A refresh recomputes the view's rows by the grid's buckets, so the
         * view's designated timestamp must take its buckets from the grid, which fits those beneath it, see
         * {@link #read}; a timestamp bucketed otherwise, or not at all, would leave rows of a recomputed bucket behind.
         */
        public boolean isBucketedByGrid(int columnId) {
            try {
                trace.of(root, columnId, nestedBucketings, true);
                if (nestedBucketings.size() == 0) {
                    return false;
                }
                // the trace meets a SAMPLE BY by its bucket, which a grid floor found as the SAMPLE BY's key is
                final GroupingPlan first = nestedBucketings.sampleByAt(0);
                if (first != null) {
                    return first == sampleBy || floor != null && bucketKey(first) == floor;
                }
                return nestedBucketings.floorAt(0) == floor;
            } finally {
                nestedBucketings.clear();
            }
        }

        /**
         * Reads the interval, time zone and offset of the grid {@link #find} found, and fits them to the nested
         * bucketings, see {@link #fitNestedBucketings}. Raises for a timestamp_floor() whose grid the view's definition
         * cannot carry, see {@link #readTimestampFloorAlignment}, and for a nested bucketing that does not fit.
         *
         * @param selectTextPosition the position of the query's text in the statement, for errors
         */
        public void read(SqlExecutionContext executionContext, TableToken baseTableToken, int selectTextPosition) throws SqlException {
            assert sampleBy != null || floor != null;
            if (floor != null) {
                final CharSequence text = floorInterval(floor);
                interval = TimestampSamplerFactory.parsePeriodStride(text, selectTextPosition + intervalPosition);
                unit = text.charAt(TimestampSamplerFactory.periodUnitIndex(text));
                final int flooredColumnId = readTimestampFloorAlignment(executionContext, floorInput, baseTableToken, selectTextPosition);
                fitNestedBucketings(floorInput, flooredColumnId, selectTextPosition);
            } else {
                interval = sampleBy.getStride();
                unit = sampleBy.getPeriodUnit();
                readSampleByAlignment(sampleBy);
                fitNestedBucketings(sampleBy.getChild(), sampleBy.getTimestampColumnId(), selectTextPosition);
            }
        }

        /**
         * Finds the grid as {@link #find(LogicalPlan, CharSequence)} does, among the bucketings that root column
         * {@code timestampIndex} copies, or among all of them when it is -1.
         */
        private boolean find(LogicalPlan root, int timestampIndex) {
            clear();
            this.root = root;
            final int timestampId = timestampIndex > -1 ? root.getOutput().getColumnId(timestampIndex) : -1;
            sampleBy = findSampleBy(root);
            if (sampleBy != null) {
                if (timestampIndex < 0) {
                    bucketIndex = copyingColumnIndex(root, sampleBy, bucketColumnId(sampleBy));
                } else if (copiesColumn(root, timestampId, sampleBy, bucketColumnId(sampleBy))) {
                    bucketIndex = timestampIndex;
                }
            }
            if (bucketIndex < 0) {
                for (LogicalPlan level = root; level != null && floor == null; level = nextLevel(level)) {
                    if (level instanceof ProjectPlan project) {
                        for (int i = 0, n = project.getExpressions().size(); i < n && floor == null; i++) {
                            if (timestampIndex < 0 || copiesColumn(root, timestampId, project, project.getOutput().getColumnId(i))) {
                                findFloor(project, i);
                            }
                        }
                    }
                }
                if (sampleBy != null && floor != null && floor == bucketKey(sampleBy)) {
                    floor = null;
                } else if (floor != null || timestampIndex > -1) {
                    sampleBy = null;
                }
            }
            if (sampleBy != null) {
                intervalPosition = sampleBy.getPeriodPosition();
            } else if (floor != null) {
                intervalPosition = floor.argumentAt(0).getPosition();
            }
            timeZonePosition = intervalPosition;
            timeZoneOffsetPosition = intervalPosition;
            return sampleBy != null || floor != null;
        }

        /**
         * Finds the timestamp_floor() call that defines visible column {@code index} of {@code project}, a select
         * level: its expression, or the grouping key that it reads as spelled, under the sorts, limits and fills of the
         * level and under its HAVING clause, whose projection of the groups may also compute the call itself. Leaves
         * {@link #floor} null for any other column.
         */
        private void findFloor(ProjectPlan project, int index) {
            if (!project.getOutput().isVisible(index)) {
                return;
            }
            BoundExpression expression = project.getExpressions().getQuick(index);
            LogicalPlan input = project.getChild();
            while (!isTimestampFloor(expression)) {
                final int columnId = readColumnId(expression);
                if (columnId < 0) {
                    return;
                }
                while (input instanceof SortPlan || input instanceof LimitPlan || input instanceof FillPlan) {
                    input = input.inputAt(0);
                }
                final ObjList<BoundExpression> expressions;
                if (input instanceof FilterPlan having && having.isHaving()) {
                    input = having.getChild();
                    expressions = ((ProjectPlan) input).getExpressions();
                } else if (input instanceof GroupingPlan grouping) {
                    expressions = grouping.getGroupingExpressions();
                } else {
                    return;
                }
                final int expressionIndex = input.getOutput().getColumnIndexById(columnId);
                if (expressionIndex < 0 || expressionIndex >= expressions.size()) {
                    return;
                }
                expression = expressions.getQuick(expressionIndex);
                input = input.inputAt(0);
            }
            floor = (FunctionExpression) expression;
            floorIndex = index;
            floorInput = input;
            floorLevel = project;
        }

        /**
         * Fits the grid to a nested bucketing: each of its buckets must lie within a grid bucket, as a refresh
         * recomputes whole grid buckets, see {@link #fits}, or else it becomes the grid, when each of its buckets holds
         * whole grid buckets, as the bucketing above it then keeps its bucket starts. Raises for a nested bucketing
         * whose buckets do neither, and for an offset that is not one.
         *
         * @param kind the nested bucketing's name for the error: SAMPLE BY, or the timestamp_floor() call's
         */
        private void fitNested(
                CharSequence kind,
                long stride,
                char nestedUnit,
                @Nullable String zone,
                @Nullable String offsetText,
                int periodPosition,
                int zonePosition,
                int offsetPosition,
                TimestampDriver driver,
                int selectTextPosition
        ) throws SqlException {
            final long nestedOffset = offsetText != null ? Dates.parseOffset(offsetText) : 0;
            final long gridOffset = Dates.parseOffset(timeZoneOffset);
            if (nestedOffset != Numbers.LONG_NULL && gridOffset != Numbers.LONG_NULL) {
                final int nestedMinutes = Numbers.decodeLowInt(nestedOffset);
                final int gridMinutes = Numbers.decodeLowInt(gridOffset);
                if (fits(stride, nestedUnit, zone, nestedMinutes, interval, unit, timeZone, gridMinutes, driver)) {
                    return;
                }
                if (fits(interval, unit, timeZone, gridMinutes, stride, nestedUnit, zone, nestedMinutes, driver)) {
                    interval = stride;
                    unit = nestedUnit;
                    timeZone = zone;
                    timeZoneOffset = offsetText != null ? offsetText : ZERO_OFFSET;
                    intervalPosition = periodPosition;
                    timeZonePosition = zonePosition;
                    timeZoneOffsetPosition = offsetPosition;
                    return;
                }
            }
            throw SqlException.position(selectTextPosition + periodPosition)
                    .put("the materialized view's sampling interval and a nested ").put(kind)
                    .put(" interval must have aligned buckets, one evenly dividing the other");
        }

        /**
         * Fits the grid to the bucketings whose bucket column {@code timestampId} of {@code input}, the view's
         * timestamp, reads through, see {@link ColumnTrace#of}: nested SAMPLE BYs and timestamp_floor() calls, each
         * by {@link #fitNested}. Raises for a nested timestamp_floor() whose grid a view's definition cannot carry, as
         * {@link #readTimestampFloorAlignment} does for the grid's own. Fits nothing once a time zone or offset of the
         * grid or of a nested SAMPLE BY is not a constant, see {@link #sampleByAlignmentText}, and for a
         * timestamp_floor() that does not floor the base table's designated timestamp, see
         * {@link #readTimestampFloorAlignment}.
         */
        private void fitNestedBucketings(LogicalPlan input, int timestampId, int selectTextPosition) throws SqlException {
            if (nonConstantAlignmentPosition > -1 || timestampId < 0) {
                return;
            }
            try {
                trace.of(input, timestampId, nestedBucketings, true);
                for (int i = 0, n = nestedBucketings.size(); i < n; i++) {
                    final GroupingPlan nestedSampleBy = nestedBucketings.sampleByAt(i);
                    if (nestedSampleBy != null) {
                        final String offsetText = sampleByAlignmentText(nestedSampleBy.getOffset());
                        final String zone = sampleByAlignmentText(nestedSampleBy.getTimezone());
                        if (nonConstantAlignmentPosition > -1) {
                            return;
                        }
                        final int periodPosition = nestedSampleBy.getPeriodPosition();
                        fitNested(
                                "SAMPLE BY",
                                nestedSampleBy.getStride(),
                                nestedSampleBy.getPeriodUnit(),
                                zone,
                                offsetText,
                                periodPosition,
                                alignmentPosition(nestedSampleBy.getTimezone(), periodPosition),
                                alignmentPosition(nestedSampleBy.getOffset(), periodPosition),
                                ColumnType.getTimestampDriver(nestedSampleBy.getOutput().getColumnType(nestedSampleBy.getBucketKeyIndex())),
                                selectTextPosition
                        );
                    } else {
                        final FunctionExpression nestedFloor = nestedBucketings.floorAt(i);
                        assert nestedFloor != null;
                        checkFloorOrigin(nestedFloor, selectTextPosition);
                        final String offsetText = floorOffset(nestedFloor, selectTextPosition);
                        final String zone = floorTimeZone(nestedFloor, selectTextPosition);
                        final CharSequence period = floorInterval(nestedFloor);
                        final int periodPosition = nestedFloor.argumentAt(0).getPosition();
                        fitNested(
                                nestedFloor.getName() + "()",
                                TimestampSamplerFactory.parsePeriodStride(period, selectTextPosition + periodPosition),
                                period.charAt(TimestampSamplerFactory.periodUnitIndex(period)),
                                zone,
                                offsetText,
                                periodPosition,
                                floorArgumentPosition(nestedFloor, 4, periodPosition),
                                floorArgumentPosition(nestedFloor, 3, periodPosition),
                                ColumnType.getTimestampDriver(nestedFloor.getDataType()),
                                selectTextPosition
                        );
                    }
                }
            } finally {
                nestedBucketings.clear();
            }
        }

        /**
         * Reads the TIME ZONE and WITH OFFSET of the SAMPLE BY the view samples by into the grid's time zone and offset.
         */
        private void readSampleByAlignment(GroupingPlan sampleBy) {
            final String offsetText = sampleByAlignmentText(sampleBy.getOffset());
            if (offsetText != null) {
                timeZoneOffset = offsetText;
            }
            timeZone = sampleByAlignmentText(sampleBy.getTimezone());
            timeZonePosition = alignmentPosition(sampleBy.getTimezone(), intervalPosition);
            timeZoneOffsetPosition = alignmentPosition(sampleBy.getOffset(), intervalPosition);
        }

        /**
         * Reads the bucket grid of the timestamp_floor call, whose arguments read {@code floorInput}, into the grid's
         * time zone and offset, the way SAMPLE BY carries TIME ZONE and WITH OFFSET, and returns the id of the column of
         * {@code floorInput} it floors: the base table's designated timestamp, read as itself, see
         * {@link #flooredTimestamp}, or through the nested bucketings {@link #fitNestedBucketings} fits. Returns -1 for a call that floors anything else, which the view's timestamp then
         * does not bucket, see {@link #isBaseTimestampColumn}: CREATE MATERIALIZED VIEW and ALTER MATERIALIZED VIEW ...
         * AS refuse it with {@link #AGGREGATING_TIMESTAMP_ERROR} once they know the query's designated timestamp. Raises
         * for a grid the definition cannot carry: a from origin other than the epoch, which every timestamp before it
         * floors to, or the epoch where it floors otherwise than the calendar grid, see {@link #isEpochOnCalendarGrid};
         * an offset or time zone that is not a constant; or a time zone other than UTC on timestamp_floor, which floors
         * to local time.
         */
        private int readTimestampFloorAlignment(
                SqlExecutionContext sqlExecutionContext,
                LogicalPlan floorInput,
                TableToken baseTableToken,
                int selectTextPosition
        ) throws SqlException {
            final int readId = flooredColumnId(floor);
            final ScanPlan scan = readId > -1 ? trace.of(floorInput, readId, null, true) : null;
            final boolean isBaseTimestamp = scan != null && isBaseTableScan(sqlExecutionContext.getCairoEngine(), scan, baseTableToken)
                    && Chars.equalsIgnoreCase(scan.getOutput().getColumnName(trace.scanColumnIndex(scan)), baseTimestampName(sqlExecutionContext, baseTableToken));
            if (isBaseTimestamp) {
                checkFloorOrigin(floor, selectTextPosition);
            }
            final String offset = floorOffset(floor, selectTextPosition);
            if (offset != null) {
                timeZoneOffset = offset;
            }
            timeZone = floorTimeZone(floor, selectTextPosition);
            timeZoneOffsetPosition = floorArgumentPosition(floor, 3, intervalPosition);
            timeZonePosition = floorArgumentPosition(floor, 4, intervalPosition);
            return isBaseTimestamp ? readId : -1;
        }

        /**
         * The text of the constant TIME ZONE or WITH OFFSET {@code value} of a SAMPLE BY, the grid's or a nested one;
         * null for none or NULL. The first value that is not a constant leaves its position in
         * {@link #nonConstantAlignmentPosition}, which CREATE MATERIALIZED VIEW and ALTER MATERIALIZED VIEW ... AS reject
         * once the compiler has rejected a non-deterministic one, see {@link #checkConstantAlignment}.
         */
        private String sampleByAlignmentText(BoundExpression value) {
            if (value instanceof ConstantExpression constant) {
                return Chars.toString(constant.getChars());
            }
            if (value != null && nonConstantAlignmentPosition < 0) {
                nonConstantAlignmentPosition = value.getPosition();
            }
            return null;
        }
    }
}
