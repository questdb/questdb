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

package io.questdb.griffin.optimiser;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;

/**
 * Rejects, for the compiles CREATE LIVE VIEW and EXPLAIN CREATE LIVE VIEW make of the SELECT of a live view, an
 * optimised plan its incremental refresh cannot drive. The refresh rebuilds the plan's operators over the rows of each
 * WAL segment, which it can do for per-row operators over a forward scan of the base table only:
 * <pre>
 * [Project]      output projection
 * Window         streaming
 *   [Project]    input projection
 *     [Filter]   residual WHERE
 *       Scan     page frames, ascending, no index, no intervals
 * </pre>
 * A sort the input order already delivers builds nothing and stands above them. The view's designated timestamp is the
 * base table's, passed through under its own name. Each reject points at the operator or column that breaks the shape,
 * and at the SELECT when what the SELECT lacks has no position of its own.
 * <p>
 * The legacy planner builds no plan, so {@code CairoEngine.createLiveView} checks what it compiles on the factories.
 */
public final class LiveViewPlanShape {
    /**
     * Rejects the plan, whose tables {@code tables} holds, when it is a live view's and the refresh cannot drive it.
     *
     * @param selectPosition the position of the SELECT the plan is of
     */
    public void reject(LogicalPlan root, PlanTables tables, int selectPosition, SqlExecutionContext executionContext) throws SqlException {
        // a refresh compiles what CREATE accepted
        if (!executionContext.isLiveViewDefinitionCompile()) {
            return;
        }
        LogicalPlan node = root;
        int orderPosition = -1;
        while (node instanceof SortPlan sort && sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER) {
            orderPosition = sort.getPosition();
            node = sort.getChild();
        }
        final ProjectPlan outputProjection = node instanceof ProjectPlan project ? project : null;
        if (outputProjection != null) {
            node = outputProjection.getChild();
        }
        if (!(node instanceof WindowPlan window)) {
            if (hasWindow(node)) {
                throw SqlException.$(node.getPosition(), "live view select must be a plain windowed scan of the base table; ")
                        .put(describe(node)).put(" is not supported yet");
            }
            throw SqlException.$(selectPosition, "live view select must contain at least one window function");
        }
        rejectCachedWindow(window);
        node = window.getChild();
        if (node instanceof ProjectPlan project) {
            node = project.getChild();
        }
        final FilterPlan filter = node instanceof FilterPlan f ? f : null;
        if (filter != null) {
            node = filter.getChild();
        }
        if (!(node instanceof ScanPlan scan)) {
            throw SqlException.$(node.getPosition(), "live view select must be a simple scan of a single WAL base table; " +
                    "joins, subqueries, GROUP BY, ORDER BY and LIMIT are not supported yet");
        }
        if (scan.getIntervalScan() != ScanPlan.IntervalScan.NONE || scan.getAccessPath() == ScanPlan.AccessPath.EMPTY) {
            // The intervals hold the predicate on the designated timestamp in the scan rather than in a residual filter,
            // which the refresh never sees, so every base row would slip through. Intervals that contradict each other
            // leave no scan at all.
            assert filter != null : "only a WHERE gives a live view's scan intervals";
            throw SqlException.$(filter.getPosition(), "live view select cannot filter on the designated timestamp yet");
        }
        if (filter != null && filterAlgorithm(filter, scan) == FilterPlan.Algorithm.FOLDED_FALSE) {
            // the generator builds an empty table in place of the scan, which reads no WAL segment
            throw SqlException.$(filter.getPosition(), "live view select cannot have a WHERE clause that is always false");
        }
        // The binder hints a live view's scan away from every index, so the refresh, which applies the residual filter
        // row by row, never meets a predicate an index access path holds instead.
        assert scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES : scan.getAccessPath();
        if (scan.getScanDirection() != SortDirection.ASCENDING) {
            // A window that orders by the designated timestamp descending streams over the backward scan an ORDER BY
            // of it reads, while the refresh drives rows in ascending WAL order. Only such a sort reads the scan
            // backwards: a window alone that orders so needs the cache, see rejectCachedWindow.
            assert orderPosition > -1 : "a backward scan without the ORDER BY that reads it";
            throw SqlException.$(orderPosition, "live view select cannot ORDER BY the designated timestamp in descending order");
        }
        rejectTimestamp(root, outputProjection, scan, tables.of(scan), selectPosition);
    }

    private static CharSequence describe(LogicalPlan node) {
        return switch (node) {
            case SortPlan _ -> "ORDER BY over a window function";
            case LimitPlan _ -> "LIMIT over a window function";
            case DistinctPlan _ -> "DISTINCT over a window function";
            case AggregatePlan _ -> "GROUP BY over a window function";
            default -> "this query shape";
        };
    }

    /**
     * How the generator applies the WHERE: the filter's own algorithm, or the scan's residual one when the filter fuses
     * into the scan.
     */
    private static FilterPlan.Algorithm filterAlgorithm(FilterPlan filter, ScanPlan scan) {
        return PlanToFactoryRules.isFusedFilter(filter) ? scan.getResidualAlgorithm() : filter.getAlgorithm();
    }

    /**
     * Whether a window is among the operators {@code plan} reads its rows from one by one. A window under a join or a
     * set operation is a second base table read, which the reject of a missing window function names.
     */
    private static boolean hasWindow(LogicalPlan plan) {
        for (LogicalPlan node = plan; node != null; node = node.inputCount() == 1 ? node.inputAt(0) : null) {
            if (node instanceof WindowPlan) {
                return true;
            }
        }
        return false;
    }

    /**
     * The column of {@code scan} the designated timestamp {@code columnId} of {@code plan} passes through from, or -1
     * when a projection on the way casts it, as {@code ts::timestamp ts ... ORDER BY ts} does. A projection designates
     * a column, which the ORDER BY it keeps may name through a cast, and a window designates its input's.
     */
    private static int baseColumnId(LogicalPlan plan, int columnId, ScanPlan scan) {
        while (plan != scan) {
            if (plan instanceof ProjectPlan project) {
                final BoundExpression expression = project.getExpressions().getQuick(project.getOutput().getColumnIndexById(columnId));
                assert expression instanceof ColumnExpression : "a projection designates a computed column";
                final ColumnExpression column = (ColumnExpression) expression;
                if (column.isCast()) {
                    return -1;
                }
                columnId = column.getColumnId();
            }
            assert !(plan instanceof WindowPlan window) || !window.getFunctionColumnIds().contains(columnId) : "a window designates its result";
            plan = plan.inputAt(0);
        }
        return columnId;
    }

    /**
     * The window factory the refresh drives is the streaming one. The optimiser picks a cached one when some window
     * function needs a second pass or reads its rows in an order the input does not deliver; the reject points at the
     * first such function.
     */
    private static void rejectCachedWindow(WindowPlan window) throws SqlException {
        for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
            if (!OperatorPlanning.isStreamedWindow(window.getSpecs().getQuick(i), window.getFunctions().getQuick(i))) {
                throw SqlException.$(window.getFunctions().getQuick(i).getPosition(), "live view select may only use window functions that support "
                        + "incremental refresh; this query requires caching or multi-pass evaluation");
            }
        }
        assert window.getAlgorithm() == WindowPlan.Algorithm.STREAMING : "a cached window over streamed functions";
    }

    /**
     * Rejects a view whose designated timestamp is not the base table's, passed through under its own name. The
     * refresh stamps every row with the view's designated timestamp, and detects out-of-order commits by comparing it
     * with the base table's: across two different columns the comparison means nothing, and a late commit would append
     * out of order into the in-memory tier, which relies on ascending timestamps.
     */
    private static void rejectTimestamp(
            LogicalPlan root,
            ProjectPlan outputProjection,
            ScanPlan scan,
            PlanTable table,
            int selectPosition
    ) throws SqlException {
        final CharSequence baseName = table.getColumnName(table.getTimestampIndex());
        final OutputSchema output = root.getOutput();
        final int timestampIndex = output.getTimestampIndex();
        // Computing a new column over the timestamp leaves no designated timestamp, even aliased back to its name, so
        // the message asks for the plain column rather than naming what was found.
        if (timestampIndex < 0) {
            throw SqlException.$(selectPosition, "live view select must project the base table's designated timestamp '")
                    .put(baseName).put("' as a plain column");
        }
        final int timestampId = output.getColumnId(timestampIndex);
        final int baseColumnId = baseColumnId(root, timestampId, scan);
        final CharSequence name = output.getColumnName(timestampIndex);
        if (baseColumnId == scan.getNativeTimestampColumnId() && Chars.equalsIgnoreCase(name, baseName)) {
            return;
        }
        // the binder projects the SELECT list, and no rewrite takes a projection over a window away
        assert outputProjection != null : "no output projection";
        final int position = outputProjection.getExpressions().getQuick(outputProjection.getOutput().getColumnIndexById(timestampId)).getPosition();
        if (baseColumnId < 0) {
            throw SqlException.$(position, "live view select must project the base table's designated timestamp '")
                    .put(baseName).put("' as a plain column");
        }
        throw SqlException.$(position, "live view select cannot override the designated timestamp; expected '")
                .put(baseName).put("', got '").put(name).put('\'');
    }

}
