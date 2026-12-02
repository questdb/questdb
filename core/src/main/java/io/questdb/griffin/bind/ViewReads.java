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

package io.questdb.griffin.bind;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanTable;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;

/**
 * The dependencies a view records, from the bound and optimised plan of its SELECT: every table the statement binds,
 * see {@link PlanTables}, but one only a sub-query reads whose values binding keeps, such as a PIVOT IN sub-query, see
 * {@link PlanTable#isReadByPlan()}, and every view, table-name function object and SHOW object binding met, each with
 * no column of its own, and for each table the columns the view reads from it and lends to its readers, see
 * {@code TableReadAuthorizer}:
 * <ul>
 *     <li>{@code *} alone for a table the statement reads every column of, see {@link WildcardReads}, which binding
 *     finds before any pass prunes a column;</li>
 *     <li>the columns each scan of the optimised plan reads.</li>
 * </ul>
 * A read of the view scans no column a reference of its text alone names, as a scan that reads its table through a
 * view records no references, see {@link ScanPlan#markReferencedColumns}, so the view lends none of them. Only the scans
 * of the plan's own tree count: a sub-query in an expression reads its tables as the reader, not through the view, so
 * the view lends none of its columns.
 * <p>
 * A scan of a view the SELECT reads reads its table through that view, and lends each column to no more reads than that
 * view does, see {@link ViewGraph#collectLentColumns}: a column that view lends to every read is lent to every read, and
 * one it lends only to the reads that set none of its OVERRIDABLE variables is lent, marked with
 * {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX}, only to such reads, as long as the SELECT sets none of them either. A
 * table keeps a column under one name: the plain name of a column another scan lends every read replaces its marked
 * name.
 */
final class ViewReads implements PlanVisitor {
    // the columns of a table the view a scan reads through lends to every read
    private final LowerCaseCharSequenceHashSet lentColumns = new LowerCaseCharSequenceHashSet();
    // the marked name of a column, to look up
    private final StringSink markedColumn = new StringSink();
    // and the ones it lends to the reads that set none of its OVERRIDABLE variables
    private final LowerCaseCharSequenceHashSet otherReadLentColumns = new LowerCaseCharSequenceHashSet();
    private LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap;
    private CairoEngine engine;
    private PlanTables planTables;
    // the number of nodes the walks have visited over the life of this object, for the tests of their cost
    private long visitCount;

    @Override
    public int visit(LogicalPlan plan) {
        visitCount++;
        if (plan instanceof ScanPlan scan) {
            collectScan(scan, planTables.of(scan));
        }
        return TreeWalk.CONTINUE;
    }

    private static LowerCaseCharSequenceHashSet addTable(
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap,
            CharSequence tableName
    ) {
        LowerCaseCharSequenceHashSet columns = depMap.get(tableName);
        if (columns == null) {
            columns = new LowerCaseCharSequenceHashSet();
            depMap.put(Chars.toString(tableName), columns);
        }
        return columns;
    }

    private void collectScan(ScanPlan scan, PlanTable table) {
        final String tableName = scan.getTableToken().getTableName();
        final LowerCaseCharSequenceHashSet columns = addTable(depMap, tableName);
        if (columns.contains("*")) {
            // "*" lends every column of the table
            return;
        }
        final ViewRead viewRead = scan.getViewRead();
        lentColumns.clear();
        otherReadLentColumns.clear();
        if (viewRead != null) {
            final ViewDefinition view = viewRead.getDefinition();
            final ViewGraph viewGraph = engine.getViewGraph();
            viewGraph.collectLentColumns(engine, view, tableName, true, lentColumns);
            if (!viewRead.isReadOverridden()) {
                viewGraph.collectLentColumns(engine, view, tableName, false, otherReadLentColumns);
            }
        }
        final IntList columnIndexes = scan.getSourceColumnIndexes();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final String columnName = table.getColumnName(columnIndexes.getQuick(i));
            if (ViewGraph.isLent(lentColumns, columnName) || !ViewGraph.isLent(otherReadLentColumns, columnName)) {
                if (columns.add(columnName)) {
                    columns.remove(markedColumn(columnName));
                }
            } else if (columns.excludes(columnName)) {
                final int index = columns.keyIndex(markedColumn(columnName));
                if (index > -1) {
                    columns.addAt(index, markedColumn.toString());
                }
            }
        }
    }

    private CharSequence markedColumn(CharSequence columnName) {
        markedColumn.clear();
        markedColumn.put(ViewDefinition.OTHER_READ_COLUMN_PREFIX).put(columnName);
        return markedColumn;
    }

    /**
     * Adds to {@code depMap} the dependencies of the view whose SELECT the plan is, see {@link ViewReads}.
     *
     * @param plan                  the optimised plan of the SELECT
     * @param planTables            the tables binding acquired, with the facts binding recorded on them
     * @param namedObjects          the objects binding met besides the tables, see {@link BindContext#namedObjects}
     * @param everyColumnReadTables the names of the tables the SELECT reads every column of, see {@link WildcardReads}
     * @param depMap                the dependency map of the view
     */
    void collect(
            CairoEngine engine,
            LogicalPlan plan,
            PlanTables planTables,
            ObjList<String> namedObjects,
            LowerCaseCharSequenceHashSet everyColumnReadTables,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap
    ) {
        for (int i = 0, n = planTables.getTableCount(); i < n; i++) {
            final PlanTable table = planTables.getQuick(i);
            if (table.isReadByPlan()) {
                final String tableName = table.getTableToken().getTableName();
                final LowerCaseCharSequenceHashSet columns = addTable(depMap, tableName);
                if (everyColumnReadTables.contains(tableName)) {
                    columns.add("*");
                }
            }
        }
        for (int i = 0, n = namedObjects.size(); i < n; i++) {
            addTable(depMap, namedObjects.getQuick(i));
        }
        this.depMap = depMap;
        this.engine = engine;
        this.planTables = planTables;
        try {
            plan.walkTopDown(this);
        } finally {
            this.depMap = null;
            this.engine = null;
            this.planTables = null;
        }
    }

    /**
     * Returns the number of nodes of optimised plans the walks of {@link #collect} have visited over the life of this
     * object. Tests check with it the cost of the walks.
     */
    long getVisitCount() {
        return visitCount;
    }
}
