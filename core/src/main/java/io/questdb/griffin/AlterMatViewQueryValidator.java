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

package io.questdb.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.griffin.engine.ops.CreateMatViewOperationImpl;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.millitime.Dates;
import org.jetbrains.annotations.Nullable;

/**
 * Checks the new SQL of {@code ALTER MATERIALIZED VIEW ... AS} against the view, under the rules of the statement
 * that need the compiled query, past those the parse checks:
 * <ul>
 *     <li>the bucket grid of the view's: the interval, unit, time zone and offset that CREATE MATERIALIZED VIEW reads
 *     from the bound query, see {@link CreateMatViewOperationImpl.SamplingGrid}, or, for a non-aggregating passthrough
 *     view, a passthrough SQL without one;</li>
 *     <li>the view's designated timestamp produced under its name and type, as the query's designated timestamp;</li>
 *     <li>for a passthrough view, that timestamp taken from the designated timestamp of the new definition's base table
 *     without transformation, through aliases and nested selects, as CREATE MATERIALIZED VIEW requires, see
 *     {@link CreateMatViewOperationImpl#isBaseTimestampColumn}: refresh replaces the base table's intervals of that
 *     timestamp in the view;</li>
 *     <li>for an aggregating view, that timestamp bucketing the designated timestamp of the new definition's base table
 *     without other transformation, as CREATE MATERIALIZED VIEW requires, see
 *     {@link CreateMatViewOperationImpl#isBaseTimestampColumn}: refresh recomputes the buckets of the base table's
 *     intervals of that timestamp;</li>
 *     <li>an implicit cast from every query column to the view column of its name, see
 *     {@link io.questdb.griffin.RecordToRowCopierUtils#isCopierConvertible(int, int)};</li>
 *     <li>no view column replaced by a differently named query column at its position, and, for a SQL that copies by
 *     position, every view column's name at its position.</li>
 * </ul>
 * The view's columns come from its sequencer metadata, which holds the column changes still in its WAL and lists the
 * view's columns in their order, with no dropped column. Errors point at the query column or the SAMPLE BY interval in
 * the statement. Once the checks pass, {@link #getColumnMappingSummary()} tells what the mapping leaves out.
 */
final class AlterMatViewQueryValidator implements MatViewQueryValidator {
    private final CreateMatViewOperationImpl.SamplingGrid grid = new CreateMatViewOperationImpl.SamplingGrid();
    private BytecodeAssembler asm;
    private TableToken baseTableToken;
    private MatViewColumnMapping.Summary columnMappingSummary;
    private CairoEngine engine;
    // whether the query column under the view's timestamp name passes the base table's designated timestamp through,
    // for a passthrough view, or buckets it, for an aggregating view, which validatePlan() tells and
    // validateMetadata() requires
    private boolean isTimestampFromBase;
    private SqlParser.AlterMatViewQuery query;
    private MatViewDefinition viewDefinition;
    private RecordMetadata viewMetadata;
    private TableToken viewToken;

    private static boolean isSameNullableName(@Nullable CharSequence l, @Nullable CharSequence r) {
        return l == null ? r == null : r != null && Chars.equalsIgnoreCase(l, r);
    }

    // Offsets compare by the minutes they shift the grid by, as the view's refresh reads them: no offset shifts it by
    // none, and '+00:15' is '00:15'.
    private static boolean isSameOffset(@Nullable CharSequence l, @Nullable CharSequence r) {
        final long minutes = offsetMinutes(l);
        return minutes != Numbers.LONG_NULL && minutes == offsetMinutes(r);
    }

    private static CharSequence nullToEmpty(@Nullable CharSequence value) {
        return value != null ? value : "";
    }

    private static long offsetMinutes(@Nullable CharSequence offset) {
        if (offset == null) {
            return 0;
        }
        final long encoded = Dates.parseOffset(offset);
        return encoded != Numbers.LONG_NULL ? Numbers.decodeLowInt(encoded) : Numbers.LONG_NULL;
    }

    @Override
    public void validateMetadata(RecordMetadata queryMetadata, boolean hasGeneratedColumnNames) throws SqlException {
        // as CREATE MATERIALIZED VIEW, once the compile has rejected a non-deterministic TIME ZONE or WITH OFFSET
        grid.checkConstantAlignment(query.sqlPosition);
        final int viewTimestampIndex = viewMetadata.getTimestampIndex();
        final CharSequence viewTimestampName = viewMetadata.getColumnName(viewTimestampIndex);
        final int viewTimestampType = viewMetadata.getColumnType(viewTimestampIndex);
        // Refresh writes the rows in the order of the query's designated timestamp, which must be the view's, under its
        // name and type.
        final int queryTimestampIndex = queryMetadata.getTimestampIndex();
        if (queryTimestampIndex < 0
                || !Chars.equalsIgnoreCase(queryMetadata.getColumnName(queryTimestampIndex), viewTimestampName)
                || queryMetadata.getColumnType(queryTimestampIndex) != viewTimestampType) {
            throw SqlException.$(query.getColumnPosition(viewTimestampName), "materialized view query must produce the view's designated timestamp as its designated timestamp [column=")
                    .put(viewTimestampName)
                    .put(", type=").put(ColumnType.nameOf(viewTimestampType))
                    .put(']');
        }
        if (!isTimestampFromBase) {
            throw SqlException.$(
                    query.getColumnPosition(viewTimestampName),
                    viewDefinition.isPassthrough()
                            ? CreateMatViewOperationImpl.PASSTHROUGH_TIMESTAMP_ERROR
                            : CreateMatViewOperationImpl.AGGREGATING_TIMESTAMP_ERROR
            );
        }

        if (hasGeneratedColumnNames) {
            // A SQL that references a column name longer than 64 characters without an alias copies by position, as
            // refresh does: the query's columns must fit the view's one to one.
            try {
                MatViewRefreshJob.validateViewSchema(viewToken, queryMetadata, viewMetadata, false);
                // Refresh copies such a SQL by position and, without a top-level wildcard, checks only the column
                // count: a SQL that CREATE stored fixed what each view column computes, a new one does not. So every
                // query column must carry the name of the view column at its position, as a name mapping would place
                // it; a moved or renamed column would otherwise land in another view column without a word.
                for (int i = 0, n = queryMetadata.getColumnCount(); i < n; i++) {
                    final CharSequence queryColumnName = queryMetadata.getColumnName(i);
                    if (viewMetadata.getColumnIndexQuiet(queryColumnName) != i) {
                        throw SqlException.$(query.getColumnPosition(queryColumnName), "materialized view column does not match the query column at the same position [view column=")
                                .put(viewMetadata.getColumnName(i))
                                .put(", query column=").put(queryColumnName)
                                .put("]; the query relies on generated column names, so refresh copies its columns by position: "
                                        + "keep each view column at its position, or give the query's columns explicit names");
                    }
                }
                MatViewColumnMapping.newRecordToRowCopier(asm, queryMetadata, viewMetadata, true, engine.getConfiguration());
            } catch (CairoException e) {
                throw SqlException.$(query.sqlPosition, e.getFlyweightMessage());
            }
            columnMappingSummary = MatViewColumnMapping.summarize(queryMetadata, viewMetadata, true);
            return;
        }

        for (int i = 0, n = queryMetadata.getColumnCount(); i < n; i++) {
            final CharSequence queryColumnName = queryMetadata.getColumnName(i);
            final int viewColumnIndex = viewMetadata.getColumnIndexQuiet(queryColumnName);
            if (viewColumnIndex < 0) {
                continue;
            }
            final int fromType = queryMetadata.getColumnType(i);
            final int toType = viewMetadata.getColumnType(viewColumnIndex);
            if (!RecordToRowCopierUtils.isCopierConvertible(fromType, toType)) {
                // the error refresh gives the same pair, see MatViewColumnMapping
                throw SqlException.$(query.getColumnPosition(queryColumnName), "inconvertible types: ")
                        .put(ColumnType.nameOf(fromType)).put(" -> ").put(ColumnType.nameOf(toType))
                        .put(" [from=").put(queryColumnName)
                        .put(", to=").put(viewMetadata.getColumnName(viewColumnIndex)).put(']');
            }
        }

        // A view column that the query stops producing, with a query column at its position that the view lacks, is
        // an accidental rename, or a drifted generated name of an older view: either keeps the view column NULL from
        // now on without a word.
        for (int i = 0, n = Math.min(viewMetadata.getColumnCount(), queryMetadata.getColumnCount()); i < n; i++) {
            final CharSequence viewColumnName = viewMetadata.getColumnName(i);
            final CharSequence queryColumnName = queryMetadata.getColumnName(i);
            if (queryMetadata.getColumnIndexQuiet(viewColumnName) < 0 && viewMetadata.getColumnIndexQuiet(queryColumnName) < 0) {
                throw SqlException.$(query.getColumnPosition(queryColumnName), "materialized view column does not match the query column at the same position [view column=")
                        .put(viewColumnName)
                        .put(", query column=").put(queryColumnName)
                        .put("]; to keep the view column, alias the query column to its name; to replace it, run ALTER MATERIALIZED VIEW ")
                        .put(viewToken.getTableName())
                        .put(" ADD COLUMN for the new column first");
            }
        }
        columnMappingSummary = MatViewColumnMapping.summarize(queryMetadata, viewMetadata, false);
    }

    @Override
    public void validatePlan(LogicalPlan root, SqlExecutionContext executionContext) throws SqlException {
        // Verify the base table token before inspecting the bound plan: if another statement dropped and re-created
        // the base table after ALTER resolved baseTableToken, a passthrough check would otherwise compare the plan's
        // new token against the stale one and reject a valid query instead of retrying.
        engine.verifyTableToken(baseTableToken);
        // the grid buckets the view's timestamp, which ALTER keeps, see checkTimestampFromBase(); a passthrough view takes
        // no grid at all
        final boolean hasGrid = grid.find(root, viewDefinition.isPassthrough() ? null : viewMetadata.getColumnName(viewMetadata.getTimestampIndex()));
        if (viewDefinition.isPassthrough()) {
            if (hasGrid) {
                throw SqlException.$(query.sqlPosition + grid.getIntervalPosition(), "materialized view without a sampling interval takes no SAMPLE BY or GROUP BY timestamp_floor() [view=")
                        .put(viewToken.getTableName()).put(']');
            }
            if (!CreateMatViewOperationImpl.isPassthroughQuery(root, baseTableToken)) {
                throw SqlException.$(query.sqlPosition, "non-aggregating materialized view takes only a non-aggregating query over its base table [view=")
                        .put(viewToken.getTableName()).put(']');
            }
            checkTimestampFromBase(root);
            return;
        }
        if (!hasGrid) {
            throw SqlException.$(query.sqlPosition, "materialized view query must keep the view's sampling interval, use SAMPLE BY or GROUP BY timestamp_floor() [interval=")
                    .put(viewDefinition.getSamplingInterval()).put(viewDefinition.getSamplingIntervalUnit()).put(']');
        }
        grid.read(executionContext, baseTableToken, query.sqlPosition);
        if (grid.getInterval() != viewDefinition.getSamplingInterval() || grid.getUnit() != viewDefinition.getSamplingIntervalUnit()) {
            throw SqlException.$(query.sqlPosition + grid.getIntervalPosition(), "materialized view query must keep the view's sampling interval [interval=")
                    .put(viewDefinition.getSamplingInterval()).put(viewDefinition.getSamplingIntervalUnit())
                    .put(", queryInterval=").put(grid.getInterval()).put(grid.getUnit())
                    .put(']');
        }
        // The grid may come from the outermost SAMPLE BY, a nested one or timestamp_floor(). A TIME ZONE or WITH OFFSET
        // that is not a constant fails in validateMetadata().
        if (grid.hasConstantAlignment()) {
            checkAlignmentKept();
        }
        checkTimestampFromBase(root);
    }

    // Fails unless the grid of the query has the time zone of the view's, ignoring case, and its offset: the grid of an
    // aggregating view stays across ALTER ... AS. The error points at the time zone, or at the offset when only that
    // differs.
    private void checkAlignmentKept() throws SqlException {
        final boolean isTimeZoneKept = isSameNullableName(grid.getTimeZone(), viewDefinition.getTimeZone());
        if (!isTimeZoneKept || !isSameOffset(grid.getTimeZoneOffset(), viewDefinition.getTimeZoneOffset())) {
            final int position = isTimeZoneKept ? grid.getTimeZoneOffsetPosition() : grid.getTimeZonePosition();
            throw SqlException.$(query.sqlPosition + position, "materialized view query must keep the view's SAMPLE BY time zone and offset [timeZone=")
                    .put(nullToEmpty(viewDefinition.getTimeZone()))
                    .put(", offset=").put(nullToEmpty(viewDefinition.getTimeZoneOffset()))
                    .put(']');
        }
    }

    // Tells whether the query column under the view's timestamp name takes the base table's designated timestamp, as
    // the view's kind requires. validateMetadata() requires the query's designated timestamp under that name, and the
    // columns of a query have unique names, so the column of that name is the one to check.
    private void checkTimestampFromBase(LogicalPlan root) {
        final CharSequence viewTimestampName = viewMetadata.getColumnName(viewMetadata.getTimestampIndex());
        final OutputSchema columns = root.getOutput();
        final int index = columns.getColumnIndexQuiet(viewTimestampName);
        if (index > -1) {
            try (TableMetadata baseTableMetadata = engine.getTableMetadata(baseTableToken)) {
                final int columnId = columns.getColumnId(index);
                isTimestampFromBase = CreateMatViewOperationImpl.isBaseTimestampColumn(
                        root,
                        columnId,
                        baseTableToken,
                        baseTableMetadata,
                        viewDefinition.isPassthrough()
                ) && (viewDefinition.isPassthrough() || grid.isBucketedByGrid(columnId));
            }
        }
    }

    /**
     * Returns what the mapping of the checked query leaves out, see {@link MatViewColumnMapping#summarize}.
     */
    @Nullable
    MatViewColumnMapping.Summary getColumnMappingSummary() {
        return columnMappingSummary;
    }

    /**
     * @param baseTableToken the base table of the new definition: the table WITH BASE names, or the view's current one
     */
    AlterMatViewQueryValidator of(
            TableToken viewToken,
            MatViewDefinition viewDefinition,
            RecordMetadata viewMetadata,
            SqlParser.AlterMatViewQuery query,
            TableToken baseTableToken,
            BytecodeAssembler asm,
            CairoEngine engine
    ) {
        this.viewToken = viewToken;
        this.viewDefinition = viewDefinition;
        this.viewMetadata = viewMetadata;
        this.query = query;
        this.baseTableToken = baseTableToken;
        this.asm = asm;
        this.engine = engine;
        this.columnMappingSummary = null;
        this.isTimestampFromBase = false;
        return this;
    }
}
