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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.view.ViewGraph;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.TestOnly;

/**
 * The dependencies a view records, from the bound and optimised plan of its SELECT: every table the statement binds,
 * see {@link PlanTables}, but one only a sub-query reads whose values binding keeps, such as a PIVOT IN sub-query, see
 * {@link PlanTable#isReadByPlan()}, and every view, table-name function object and SHOW object binding met, each with
 * no column of its own, and for each table the columns the view reads from it and lends to its readers, see
 * {@code AbstractPartitionFrameCursorFactory.authorizeSelect()}:
 * <ul>
 *     <li>{@code *} for a table the statement reads every column of, see {@link PlanTable#isEveryColumnRead()}, which
 *     binding marks before any pass prunes a column;</li>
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
 * {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX}, only to such reads, as long as the SELECT sets none of them either.
 * <p>
 * The principal's own reads, which {@link #authorizeOwnReads} checks, are the columns the scan of a read of the SELECT
 * itself authorizes, see {@link ScanPlan#getAuthorizedColumnIndexes()}, that no view lends to the SELECT, see
 * {@link ViewGraph#removeLentColumns}: those the SELECT names of a table it reads itself, even the ones no scan reads,
 * and those the scans read.
 */
public final class ViewReads implements Mutable, PlanVisitor {
    // the tables a scan reads directly, through no view of the SELECT
    private final LowerCaseCharSequenceHashSet directReadTables = new LowerCaseCharSequenceHashSet();
    // the columns of a table the view a scan reads through lends to every read
    private final LowerCaseCharSequenceHashSet lentColumns = new LowerCaseCharSequenceHashSet();
    // and the ones it lends to the reads that set none of its OVERRIDABLE variables
    private final LowerCaseCharSequenceHashSet otherReadLentColumns = new LowerCaseCharSequenceHashSet();
    // the names authorizeOwnReads() checks for one table, sorted
    private final ObjList<CharSequence> ownReadColumnNames = new ObjList<>();
    // the tables the scans read, by name
    private final LowerCaseCharSequenceObjHashMap<TableToken> ownReadTables = new LowerCaseCharSequenceObjHashMap<>();
    // the views the scans read their tables through, by name
    private final LowerCaseCharSequenceObjHashMap<ViewDefinition> ownReadViews = new LowerCaseCharSequenceObjHashMap<>();
    // per table, the columns the scans authorize that no view lends to the SELECT
    private final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> ownReads = new LowerCaseCharSequenceObjHashMap<>();
    // the names of the columns of one scan that no view lends to the SELECT
    private final ObjList<CharSequence> readColumnNames = new ObjList<>();
    private LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap;
    private CairoEngine engine;
    private PlanTables planTables;
    // the principal of the view statement, whose own reads collect() records
    private SecurityContext securityContext;
    // the number of nodes the walks have visited over the life of this object, for the tests of their cost
    private long visitCount;

    /**
     * Checks that the principal may read what the scans {@link #collect} found read: the views the scans read their
     * tables through, which lend the scans the columns they lend, and the columns the SELECT names or the scans read
     * that no view lends to the SELECT, or any column of a table a scan reads directly without naming or reading a
     * column of it, as a scan that counts the rows does. The view lends what its scans read to its readers. Opening
     * the plan would check the same, see {@code AbstractPartitionFrameCursorFactory.authorizeSelect()}, but the view
     * statements open no cursor of their SELECT, whose open does work in proportion to the data.
     */
    public void authorizeOwnReads() {
        final ObjList<CharSequence> viewNames = ownReadViews.keys();
        for (int i = 0, n = viewNames.size(); i < n; i++) {
            securityContext.authorizeSelect(ownReadViews.get(viewNames.getQuick(i)));
        }
        final ObjList<CharSequence> tableNames = ownReadTables.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final CharSequence tableName = tableNames.getQuick(i);
            final LowerCaseCharSequenceHashSet columns = ownReads.get(tableName);
            ownReadColumnNames.clear();
            if (columns != null) {
                for (int j = 0, m = columns.getKeyCount(); j < m; j++) {
                    final CharSequence columnName = columns.getKey(j);
                    if (columnName != null) {
                        ownReadColumnNames.add(columnName);
                    }
                }
            }
            if (ownReadColumnNames.size() > 0) {
                ownReadColumnNames.sort(Chars::compare);
                securityContext.authorizeSelect(ownReadTables.get(tableName), ownReadColumnNames);
            } else if (directReadTables.contains(tableName)) {
                securityContext.authorizeSelectOnAnyColumn(ownReadTables.get(tableName));
            }
        }
    }

    @Override
    public void clear() {
        directReadTables.clear();
        lentColumns.clear();
        otherReadLentColumns.clear();
        ownReadColumnNames.clear();
        ownReadTables.clear();
        ownReadViews.clear();
        ownReads.clear();
        readColumnNames.clear();
        depMap = null;
        engine = null;
        planTables = null;
        securityContext = null;
    }

    /**
     * Adds to {@code depMap} the dependencies of the view whose SELECT the plan is, see {@link ViewReads}, and records
     * the principal's own reads for {@link #authorizeOwnReads}, replacing what an earlier call recorded.
     *
     * @param securityContext the principal of the view statement, who takes the columns of the views below a view the
     *                        SELECT reads that it may read itself, see {@link ViewGraph#removeLentColumns}
     * @param plan            the optimised plan of the SELECT
     * @param planTables      the tables binding acquired, with the facts binding recorded on them
     * @param namedObjects    the objects binding met besides the tables, see {@code SqlBinder.getNamedObjects()}
     * @param depMap          the dependency map of the view
     */
    public void collect(
            CairoEngine engine,
            SecurityContext securityContext,
            LogicalPlan plan,
            PlanTables planTables,
            ObjList<String> namedObjects,
            LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap
    ) {
        clear();
        for (int i = 0, n = planTables.getTableCount(); i < n; i++) {
            final PlanTable table = planTables.getQuick(i);
            if (table.isReadByPlan()) {
                final LowerCaseCharSequenceHashSet columns = addTable(depMap, table.getTableToken().getTableName());
                if (table.isEveryColumnRead()) {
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
        this.securityContext = securityContext;
        plan.walkTopDown(this);
        dropColumnsCoveredByWildcard(depMap);
    }

    /**
     * Returns the number of nodes of optimised plans the walks of {@link #collect} have visited over the life of this
     * object. Tests check with it the cost of the walks.
     */
    @TestOnly
    public long getVisitCount() {
        return visitCount;
    }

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

    // Leaves only "*" in the columns of each table whose columns include it: "*" lends every column of the table, and
    // AbstractPartitionFrameCursorFactory.authorizeSelect() consults none of the names next to it. Drops the marked
    // name of a column that the columns lend under its plain name as well.
    private static void dropColumnsCoveredByWildcard(LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> depMap) {
        final ObjList<CharSequence> tableNames = depMap.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final CharSequence tableName = tableNames.getQuick(i);
            final LowerCaseCharSequenceHashSet columns = depMap.get(tableName);
            if (columns.size() > 1 && columns.contains("*")) {
                // a set of its own: the cleared one would keep the capacity of every column it held
                final LowerCaseCharSequenceHashSet wildcard = new LowerCaseCharSequenceHashSet();
                wildcard.add("*");
                depMap.put(tableName, wildcard);
            } else if (hasCoveredMarkedColumn(columns)) {
                final LowerCaseCharSequenceHashSet keptColumns = new LowerCaseCharSequenceHashSet();
                for (int j = 0, m = columns.getKeyCount(); j < m; j++) {
                    final CharSequence column = columns.getKey(j);
                    if (column != null && !isCoveredMarkedColumn(columns, column)) {
                        keptColumns.add(column);
                    }
                }
                depMap.put(tableName, keptColumns);
            }
        }
    }

    private static boolean hasCoveredMarkedColumn(LowerCaseCharSequenceHashSet columns) {
        for (int i = 0, n = columns.getKeyCount(); i < n; i++) {
            final CharSequence column = columns.getKey(i);
            if (column != null && isCoveredMarkedColumn(columns, column)) {
                return true;
            }
        }
        return false;
    }

    // whether the column is the marked name of a column the columns also lend under its plain name
    private static boolean isCoveredMarkedColumn(LowerCaseCharSequenceHashSet columns, CharSequence column) {
        return column.charAt(0) == ViewDefinition.OTHER_READ_COLUMN_PREFIX && columns.contains(column.subSequence(1, column.length()));
    }

    private void collectScan(ScanPlan scan, PlanTable table) {
        final TableToken tableToken = scan.getTableToken();
        final String tableName = tableToken.getTableName();
        final LowerCaseCharSequenceHashSet columns = addTable(depMap, tableName);
        final ViewDefinition view = scan.getViewDefinition();
        final ViewGraph viewGraph = engine.getViewGraph();
        lentColumns.clear();
        otherReadLentColumns.clear();
        if (view != null) {
            ownReadViews.put(view.getViewToken().getTableName(), view);
            viewGraph.collectLentColumns(engine, view, tableName, true, lentColumns);
            if (!scan.isViewReadOverridden()) {
                viewGraph.collectLentColumns(engine, view, tableName, false, otherReadLentColumns);
            }
        } else {
            directReadTables.add(tableName);
        }
        ownReadTables.put(tableName, tableToken);
        final IntList columnIndexes = scan.getSourceColumnIndexes();
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            final String columnName = table.getColumnName(columnIndexes.getQuick(i));
            if (!ViewGraph.isLent(lentColumns, columnName) && ViewGraph.isLent(otherReadLentColumns, columnName)) {
                columns.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + columnName);
            } else {
                columns.add(columnName);
            }
        }
        // the columns the scan of the read authorizes, see AbstractPartitionFrameCursorFactory.authorizeSelect()
        final IntList authorizedColumnIndexes = scan.getAuthorizedColumnIndexes();
        readColumnNames.clear();
        for (int i = 0, n = authorizedColumnIndexes.size(); i < n; i++) {
            readColumnNames.add(table.getColumnName(authorizedColumnIndexes.getQuick(i)));
        }
        if (view != null) {
            viewGraph.removeLentColumns(
                    engine,
                    securityContext,
                    view,
                    scan.getOverriddenReadLenders(),
                    tableName,
                    scan.isViewReadOverridden(),
                    readColumnNames
            );
        }
        for (int i = 0, n = readColumnNames.size(); i < n; i++) {
            addTable(ownReads, tableName).add(readColumnNames.getQuick(i));
        }
    }
}
