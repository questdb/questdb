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
import io.questdb.cairo.TableReadAuthorizer;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedRoom;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.TestOnly;

/**
 * Walks the optimised plan of a query level of the SELECT a view or live view definition records, which the statement
 * opens no cursor of: checks that the principal may read what each scan of the level reads, as the open of the scan's
 * cursor would, see {@link TableReadAuthorizer}, and, for the statement's own level of a view, collects the
 * dependencies the view records, see {@link #authorizeAndCollect}.
 * <p>
 * The dependencies of a view are every table the statement binds, see {@link PlanTables}, but one only a sub-query
 * reads whose values binding keeps, such as a PIVOT IN sub-query, see {@link PlanTable#isReadByPlan()}, and every view,
 * table-name function object and SHOW object binding met, each with no column of its own, and for each table the
 * columns the view reads from it and lends to its readers:
 * <ul>
 *     <li>{@code *} alone for a table the statement reads every column of, which binding finds before any pass prunes a
 *     column;</li>
 *     <li>the columns each scan of the optimised plan reads.</li>
 * </ul>
 * A read of the view scans no column a reference of its text alone names, as a scan that reads its table through a
 * view records no references, see {@link ScanPlan#markReferencedColumns}, so the view lends none of them. Expression
 * sub-queries reachable from the optimised plan (including table-function argument sub-queries) read their tables
 * through the view, so their scans count as well; PIVOT IN sub-queries run at compile time and leave the plan.
 * <p>
 * A scan of a view the SELECT reads reads its table through that view, and lends each column to no more reads than that
 * view, as the SELECT bound it, does, see {@link ViewGraph#collectLentColumns}: a column that view lends to every read is
 * lent to every read, and one it lends only to the reads that set none of its OVERRIDABLE variables is lent, marked with
 * {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX}, only to such reads, as long as the SELECT sets none of them either. A
 * table keeps a column under one name: the plain name of a column another scan lends every read replaces its marked
 * name. The authorization, in turn, asks about the columns the view lends as it is defined at the time of the check.
 */
final class ViewDefinitionReads {
    private final IntHashSet authorizedColumnSet = new IntHashSet();
    private final RetainedRoom authorizedColumnSetRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final IntList authorizedColumns = new IntList();
    private final RetainedRoom authorizedColumnsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    // the columns of a table the view a scan reads through lends to every read
    private final LowerCaseCharSequenceHashSet lentColumns = new LowerCaseCharSequenceHashSet();
    // the marked name of a column, to look up
    private final StringSink markedColumn = new StringSink();
    // and the ones it lends to the reads that set none of its OVERRIDABLE variables
    private final LowerCaseCharSequenceHashSet otherReadLentColumns = new LowerCaseCharSequenceHashSet();
    private final ObjList<Subquery> pendingSubqueries = new ObjList<>();
    private final ObjHashSet<Subquery> reachedSubqueries = new ObjHashSet<>();
    private final ExpressionVisitor cursorCollector = expression -> {
        if (expression instanceof CursorExpression cursor) {
            final Subquery subquery = cursor.getSubquery();
            if (reachedSubqueries.add(subquery)) {
                pendingSubqueries.add(subquery);
            }
        }
        final ObjList<Subquery> folded = expression.getFoldedSubqueries();
        if (folded != null) {
            for (int i = 0, n = folded.size(); i < n; i++) {
                final Subquery subquery = folded.getQuick(i);
                if (reachedSubqueries.add(subquery)) {
                    pendingSubqueries.add(subquery);
                }
            }
        }
        return TreeWalk.CONTINUE;
    };
    // collects the scans of the query level the walk visits
    private final PlanVisitor scanCollector = this::visitNode;
    // the scans of the query level the walk visits
    private final ObjList<ScanPlan> scans = new ObjList<>();
    private final PlanExpressionVisitor subqueryVisitor = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(cursorCollector);
            return expression;
        }
    };
    private TableFunctionSources functionSources;
    // the number of nodes the walks have visited over the life of this object, for the tests of their cost
    private long visitCount;

    private static LowerCaseCharSequenceHashSet addTable(
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            CharSequence tableName
    ) {
        LowerCaseCharSequenceHashSet columns = dependencies.get(tableName);
        if (columns == null) {
            columns = new LowerCaseCharSequenceHashSet();
            dependencies.put(Chars.toString(tableName), columns);
        }
        return columns;
    }

    private void authorizeScans(SqlExecutionContext executionContext, PlanTables planTables, int count) throws SqlException {
        for (int i = 0; i < count; i++) {
            final ScanPlan scan = scans.getQuick(i);
            final IntList baseColumns = scan.getAuthorizedColumnIndexes();
            final IntList inAllColumns = scan.getInAllColumnIndexes();
            final IntList columns;
            if (inAllColumns.size() == 0) {
                columns = baseColumns;
            } else {
                authorizedColumns.clear();
                authorizedColumns.addAll(baseColumns);
                authorizedColumnSet.clear();
                for (int j = 0, m = baseColumns.size(); j < m; j++) {
                    authorizedColumnSet.add(baseColumns.getQuick(j));
                }
                for (int j = 0, m = inAllColumns.size(); j < m; j++) {
                    final int colIndex = inAllColumns.getQuick(j);
                    if (authorizedColumnSet.add(colIndex)) {
                        authorizedColumns.add(colIndex);
                    }
                }
                columns = authorizedColumns;
            }
            TableReadAuthorizer.authorizeSelect(
                    executionContext,
                    scan.getTableToken(),
                    scan.getViewRead(),
                    columns,
                    planTables.of(scan).getTableDescriptor(),
                    scan.isUpdate()
            );
        }
    }

    private void collectScan(
            CairoEngine engine,
            ScanPlan scan,
            PlanTable table,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies
    ) {
        final String tableName = scan.getTableToken().getTableName();
        final LowerCaseCharSequenceHashSet columns = addTable(dependencies, tableName);
        if (columns.contains("*")) {
            // "*" lends every column of the table
            return;
        }
        final ViewRead viewRead = scan.getViewRead();
        if (viewRead != null) {
            collectViewLentColumns(engine, viewRead, tableName);
        } else {
            lentColumns.clear();
            otherReadLentColumns.clear();
        }
        final boolean hasOtherReadWildcard = columns.contains(ViewDefinition.OTHER_READ_WILDCARD);
        collectScanColumns(scan.getSourceColumnIndexes(), table, columns, hasOtherReadWildcard);
        collectScanColumns(scan.getInAllColumnIndexes(), table, columns, hasOtherReadWildcard);
    }

    private void collectScanColumns(
            IntList columnIndexes,
            PlanTable table,
            LowerCaseCharSequenceHashSet columns,
            boolean hasOtherReadWildcard
    ) {
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final String columnName = table.getColumnName(columnIndexes.getQuick(i));
            if (ViewGraph.isLent(lentColumns, columnName) || !ViewGraph.isLent(otherReadLentColumns, columnName)) {
                if (columns.add(columnName)) {
                    columns.remove(markedColumn(columnName));
                }
            } else if (!hasOtherReadWildcard && columns.excludes(columnName)) {
                final int index = columns.keyIndex(markedColumn(columnName));
                if (index > -1) {
                    columns.addAt(index, markedColumn.toString());
                }
            }
        }
    }

    private void collectViewLentColumns(CairoEngine engine, ViewRead viewRead, CharSequence tableName) {
        lentColumns.clear();
        otherReadLentColumns.clear();
        final ViewDefinition view = viewRead.getDefinition();
        final ViewGraph viewGraph = engine.getViewGraph();
        viewGraph.collectLentColumns(engine, view, tableName, true, lentColumns);
        if (!viewRead.isReadOverridden()) {
            viewGraph.collectLentColumns(engine, view, tableName, false, otherReadLentColumns);
        }
    }

    private void collectWildcardScan(
            CairoEngine engine,
            ScanPlan scan,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies
    ) {
        final String tableName = scan.getTableToken().getTableName();
        final LowerCaseCharSequenceHashSet columns = addTable(dependencies, tableName);
        if (columns.contains("*")) {
            return;
        }
        final ViewRead viewRead = scan.getViewRead();
        if (viewRead == null) {
            columns.clear();
            columns.add("*");
            return;
        }
        collectViewLentColumns(engine, viewRead, tableName);
        if (ViewGraph.isLent(lentColumns, "*")) {
            columns.clear();
            columns.add("*");
        } else if (ViewGraph.isLent(otherReadLentColumns, "*")) {
            columns.add(ViewDefinition.OTHER_READ_WILDCARD);
        }
    }

    private CharSequence markedColumn(CharSequence columnName) {
        markedColumn.clear();
        markedColumn.put(ViewDefinition.OTHER_READ_COLUMN_PREFIX).put(columnName);
        return markedColumn;
    }

    private TreeWalk visitNode(LogicalPlan plan) {
        visitCount++;
        if (plan instanceof ScanPlan scan) {
            scans.add(scan);
        }
        if (functionSources != null) {
            plan.visitReads(subqueryVisitor);
            if (plan instanceof FunctionSourcePlan source) {
                final FunctionExpression call = functionSources.getCall(source);
                if (call != null) {
                    call.walk(cursorCollector);
                }
            }
        }
        return TreeWalk.CONTINUE;
    }

    private void walk(LogicalPlan plan) {
        scans.clear();
        plan.walkTopDown(scanCollector);
    }

    /**
     * Checks that the principal may read what each scan of the statement's own level of the SELECT of a view reads,
     * and collects into {@code dependencies}, replacing what the map held, the dependencies the view records,
     * including scans of expression sub-queries reachable from the optimised plan.
     *
     * @param plan                      the optimised plan of the SELECT
     * @param planTables                the tables binding acquired, with the facts binding recorded on them
     * @param functionSources           the prepared table-function sources, whose calls may hold expression sub-queries
     * @param namedObjects              the objects binding met besides the tables, see
     *                                  {@link io.questdb.griffin.bind.SqlBinder#getNamedObjects()}
     * @param everyColumnReadScans      the scans through which the SELECT reads every column of their tables, see
     *                                  {@link io.questdb.griffin.bind.SqlBinder#getEveryColumnReadTables()}
     * @param everyColumnReadSubqueries at the same index as {@code everyColumnReadScans}, the owning sub-query or null
     */
    void authorizeAndCollect(
            SqlExecutionContext executionContext,
            LogicalPlan plan,
            PlanTables planTables,
            TableFunctionSources functionSources,
            ObjList<String> namedObjects,
            ObjList<ScanPlan> everyColumnReadScans,
            ObjList<Subquery> everyColumnReadSubqueries,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies
    ) throws SqlException {
        this.functionSources = functionSources;
        try {
            walk(plan);
            final int rootScanCount = scans.size();
            authorizeScans(executionContext, planTables, rootScanCount);
            while (pendingSubqueries.size() > 0) {
                pendingSubqueries.popLast().getRoot().walkTopDown(scanCollector);
            }
            dependencies.clear();
            for (int i = 0, n = planTables.getTableCount(); i < n; i++) {
                final PlanTable table = planTables.getQuick(i);
                if (table.isReadByPlan()) {
                    addTable(dependencies, table.getTableToken().getTableName());
                }
            }
            for (int i = 0, n = namedObjects.size(); i < n; i++) {
                addTable(dependencies, namedObjects.getQuick(i));
            }
            final CairoEngine engine = executionContext.getCairoEngine();
            for (int i = 0, n = everyColumnReadScans.size(); i < n; i++) {
                final Subquery owner = everyColumnReadSubqueries.getQuick(i);
                if (owner == null || reachedSubqueries.contains(owner)) {
                    collectWildcardScan(engine, everyColumnReadScans.getQuick(i), dependencies);
                }
            }
            for (int i = 0, n = scans.size(); i < n; i++) {
                final ScanPlan scan = scans.getQuick(i);
                collectScan(engine, scan, planTables.of(scan), dependencies);
            }
        } finally {
            this.functionSources = null;
            authorizedColumns.clear();
            authorizedColumnSet.clear();
            scans.clear();
            pendingSubqueries.clear();
            reachedSubqueries.clear();
            lentColumns.clear();
            otherReadLentColumns.clear();
            markedColumn.clear();
        }
    }

    /**
     * Checks that the principal may read what each scan of a query level of the SELECT of a view or live view
     * definition reads.
     */
    void authorize(SqlExecutionContext executionContext, LogicalPlan plan, PlanTables planTables) throws SqlException {
        try {
            walk(plan);
            authorizeScans(executionContext, planTables, scans.size());
        } finally {
            authorizedColumns.clear();
            authorizedColumnSet.clear();
            scans.clear();
        }
    }

    void clear() {
        authorizedColumnsRoom.clearAndTrim(authorizedColumns);
        authorizedColumnSetRoom.clearAndTrim(authorizedColumnSet);
    }

    @TestOnly
    int getAuthorizedColumnSetCapacity() {
        return authorizedColumnSet.capacity();
    }

    @TestOnly
    int getAuthorizedColumnsCapacity() {
        return authorizedColumns.capacity();
    }

    /**
     * Returns the number of nodes of optimised plans the walks have visited over the life of this object. Tests check
     * with it the cost of the walks.
     */
    long getVisitCount() {
        return visitCount;
    }
}
