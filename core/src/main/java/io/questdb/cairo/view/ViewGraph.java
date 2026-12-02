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

package io.questdb.cairo.view;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.griffin.model.QueryModel;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FiberLocal;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Holds view definitions.
 * This object is always in-use, even when the node is a read-only replica.
 */
public class ViewGraph implements Mutable {
    private static final BiConsumer<ObjList<TableToken>, TableToken> ADD = ObjList::add;
    private static final Function<CharSequence, ViewDependencyList> CREATE_DEPENDENCY_LIST = name -> new ViewDependencyList();
    private static final BiConsumer<ObjList<TableToken>, TableToken> REMOVE = ObjList::remove;
    private static final FiberLocal<LowerCaseCharSequenceHashSet> tlLentColumns = new FiberLocal<>(LowerCaseCharSequenceHashSet::new);
    private static final FiberLocal<LowerCaseCharSequenceHashSet> tlVisitedViews = new FiberLocal<>(LowerCaseCharSequenceHashSet::new);
    private final ConcurrentHashMap<ViewDefinition> definitionsByTableDirName = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ViewDependencyList> dependentViewsByTableName = new ConcurrentHashMap<>(false);

    /**
     * Whether the columns {@link #collectLentColumns} collected lend the column.
     */
    public static boolean isLent(LowerCaseCharSequenceHashSet lentColumns, CharSequence columnName) {
        return lentColumns.contains("*") || lentColumns.contains(columnName);
    }

    public synchronized boolean addView(ViewDefinition viewDefinition) {
        final TableToken viewToken = viewDefinition.getViewToken();
        final ViewDefinition prevDefinition = definitionsByTableDirName.putIfAbsent(viewToken.getDirName(), viewDefinition);
        if (prevDefinition != null) {
            // WAL table directories are unique, so we don't expect previous value ever,
            // but if it happens somehow, we should ot update dependencies again, just return
            return false;
        }
        updateDependencies(viewToken, viewDefinition, ADD);
        return true;
    }

    @TestOnly
    @Override
    public void clear() {
        definitionsByTableDirName.clear();
        dependentViewsByTableName.clear();
    }

    /**
     * Adds to the sink the columns of the table that the view lends to a read of it. A read that sets an OVERRIDABLE
     * variable of the view or of a view it reads, isReadOverridden true, can make the view read any column the
     * variable sees, so the view lends it only the columns it lends to every read, those its dependencies list without
     * {@link ViewDefinition#OTHER_READ_COLUMN_PREFIX}. Any other read also takes the columns the dependencies list with
     * the mark, which the view reads through views that lend them only to such reads, and the columns the views it
     * reads lend such reads as they are defined now: a view records what it reads through another view as of its own
     * CREATE VIEW or ALTER VIEW, which a later ALTER VIEW of the other view does not update. A {@code *} stands for
     * every column: it lands in the sink as {@code *} and ends the walk.
     */
    public void collectLentColumns(
            CairoEngine engine,
            ViewDefinition view,
            CharSequence tableName,
            boolean isReadOverridden,
            LowerCaseCharSequenceHashSet sink
    ) {
        if (isReadOverridden) {
            final LowerCaseCharSequenceHashSet columns = view.getDependencies().get(tableName);
            if (columns != null) {
                addReadColumns(columns, false, sink);
            }
            return;
        }
        final LowerCaseCharSequenceHashSet visitedViews = tlVisitedViews.get();
        visitedViews.clear();
        walkReads(engine, view, tableName, sink, visitedViews);
    }

    public void getDependentViews(TableToken tableToken, ObjList<TableToken> sink) {
        final ViewDependencyList list = getOrCreateDependentViews(tableToken.getTableName());
        final ReadOnlyObjList<TableToken> dependentViews = list.lockForRead();
        try {
            sink.addAll(dependentViews);
        } finally {
            list.unlockAfterRead();
        }
    }

    public ViewDefinition getViewDefinition(TableToken viewToken) {
        return definitionsByTableDirName.get(viewToken.getDirName());
    }

    public void getViews(ObjList<TableToken> sink) {
        for (ViewDefinition viewDefinition : definitionsByTableDirName.values()) {
            sink.add(viewDefinition.getViewToken());
        }
    }

    /**
     * Whether the view reads the table, directly or through the views it reads as they are defined now, see
     * {@link #collectLentColumns}.
     */
    public boolean readsTable(CairoEngine engine, ViewDefinition view, CharSequence tableName) {
        final LowerCaseCharSequenceHashSet visitedViews = tlVisitedViews.get();
        visitedViews.clear();
        return walkReads(engine, view, tableName, null, visitedViews);
    }

    /**
     * Removes from the names of the columns of the table a read takes through the view those the view lends to the
     * read, see {@link #collectLentColumns}, and keeps the ones the read needs the principal's own permission on. A
     * read that sets an OVERRIDABLE variable of a view below the view, through the views {@code lenderViewNames} lists,
     * see {@code ScanPlan.getOverriddenReadLenders()}, also takes the columns each of those the principal may read
     * lends every read as it is defined now, see {@link SecurityContext#isSelectAuthorized}: the principal could set
     * the variable reading that view itself. The scan of the read and the view statements, which open no scan of their
     * SELECT, check the principal on the columns this keeps.
     */
    public void removeLentColumns(
            CairoEngine engine,
            SecurityContext securityContext,
            ViewDefinition view,
            ObjList<String> lenderViewNames,
            CharSequence tableName,
            boolean isReadOverridden,
            ObjList<CharSequence> columnNames
    ) {
        if (columnNames.size() == 0) {
            return;
        }
        final LowerCaseCharSequenceHashSet lentColumns = tlLentColumns.get();
        lentColumns.clear();
        collectLentColumns(engine, view, tableName, isReadOverridden, lentColumns);
        removeLentColumns(lentColumns, columnNames);
        for (int i = 0, n = lenderViewNames.size(); i < n && columnNames.size() > 0; i++) {
            final ViewDefinition lender = innerView(engine, lenderViewNames.getQuick(i));
            if (lender != null && securityContext.isSelectAuthorized(lender)) {
                lentColumns.clear();
                collectLentColumns(engine, lender, tableName, true, lentColumns);
                removeLentColumns(lentColumns, columnNames);
            }
        }
    }

    public synchronized void removeView(TableToken viewToken) {
        final ViewDefinition viewDefinition = definitionsByTableDirName.remove(viewToken.getDirName());
        if (viewDefinition == null) {
            // view has been dropped concurrently
            return;
        }

        updateDependencies(viewToken, viewDefinition, REMOVE);
    }

    public synchronized boolean updateView(
            TableToken viewToken,
            @NotNull String viewSql,
            @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            long seqTxn,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        final ViewDefinition currentDefinition = getViewDefinition(viewToken);
        if (currentDefinition == null) {
            // view has been dropped concurrently
            return false;
        }
        if (seqTxn <= currentDefinition.getSeqTxn()) {
            // view has been updated to a higher txn, or called from primary wal apply job
            return false;
        }

        final ViewDefinition newDefinition = new ViewDefinition();
        // A redefinition, by ALTER VIEW or CREATE OR REPLACE VIEW or the WAL replay of one,
        // carries the audit setting over: only CREATE VIEW decides it.
        newDefinition.init(viewToken, viewSql, dependencies, seqTxn, currentDefinition.isAudited());

        try (BlockFileWriter definitionWriter = blockFileWriter) {
            path.concat(viewToken).concat(ViewDefinition.VIEW_DEFINITION_FILE_NAME);
            definitionWriter.of(path.$());
            ViewDefinition.append(newDefinition, definitionWriter);
        }

        definitionsByTableDirName.put(viewToken.getDirName(), newDefinition);

        updateDependencies(viewToken, currentDefinition, REMOVE);
        updateDependencies(viewToken, newDefinition, ADD);
        return true;
    }

    /**
     * Validates that updating a view with the given query model would not create a cycle.
     * Since referencedViews contains all transitively expanded views from parsing,
     * a cycle exists if and only if viewToken appears in that list.
     *
     * @param viewToken the view being altered
     * @param model     the query model containing referenced views
     * @throws CairoException if a circular dependency would be created
     */
    public void validateNoCycle(TableToken viewToken, QueryModel model) {
        final ObjList<ViewDefinition> referencedViews = model.getReferencedViews();

        for (int i = 0, n = referencedViews.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(referencedViews.get(i).getViewToken().getTableName(), viewToken.getTableName())) {
                if (i == 0) {
                    throw CairoException.critical(0)
                            .put("circular dependency detected: view '").put(viewToken.getTableName())
                            .put("' cannot reference itself");
                } else {
                    final CharSequence directDep = referencedViews.get(0).getViewToken().getTableName();
                    throw CairoException.critical(0)
                            .put("circular dependency detected: '").put(viewToken.getTableName())
                            .put("' cannot depend on '").put(directDep)
                            .put("' because '").put(directDep)
                            .put("' already depends on '").put(viewToken.getTableName()).put('\'');
                }
            }
        }
    }

    /**
     * Adds the columns a dependency entry lends to the sink, with those it lends only to the reads that set none of the
     * view's OVERRIDABLE variables when isOtherReadLent holds, without their mark. Returns true once the sink holds
     * {@code *}.
     */
    private static boolean addReadColumns(LowerCaseCharSequenceHashSet columns, boolean isOtherReadLent, LowerCaseCharSequenceHashSet sink) {
        if (columns.contains("*") || isOtherReadLent && columns.contains(ViewDefinition.OTHER_READ_WILDCARD)) {
            sink.add("*");
            return true;
        }
        for (int i = 0, n = columns.getKeyCount(); i < n; i++) {
            final CharSequence column = columns.getKey(i);
            if (column != null) {
                if (column.charAt(0) != ViewDefinition.OTHER_READ_COLUMN_PREFIX) {
                    sink.add(column);
                } else if (isOtherReadLent) {
                    sink.add(column.subSequence(1, column.length()));
                }
            }
        }
        return false;
    }

    private static void removeLentColumns(LowerCaseCharSequenceHashSet lentColumns, ObjList<CharSequence> columnNames) {
        int keptCount = 0;
        for (int i = 0, n = columnNames.size(); i < n; i++) {
            final CharSequence columnName = columnNames.getQuick(i);
            if (!isLent(lentColumns, columnName)) {
                columnNames.setQuick(keptCount++, columnName);
            }
        }
        columnNames.setPos(keptCount);
    }

    @NotNull
    private ViewDependencyList getOrCreateDependentViews(CharSequence tableName) {
        return dependentViewsByTableName.computeIfAbsent(tableName, CREATE_DEPENDENCY_LIST);
    }

    private @Nullable ViewDefinition innerView(CairoEngine engine, CharSequence name) {
        final TableToken token = engine.getTableTokenIfExists(name);
        return token != null && token.isView() ? getViewDefinition(token) : null;
    }

    private void updateDependencies(TableToken viewToken, ViewDefinition viewDefinition, BiConsumer<ObjList<TableToken>, TableToken> operation) {
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = viewDefinition.getDependencies();
        final ObjList<CharSequence> tableNames = dependencies.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final ViewDependencyList list = getOrCreateDependentViews(tableNames.getQuick(i));
            final ObjList<TableToken> dependentViews = list.lockForWrite();
            try {
                operation.accept(dependentViews, viewToken);
            } finally {
                list.unlockAfterWrite();
            }
        }
    }

    /**
     * Walks what the view reads of the table, directly or through the views it reads. Without a sink, returns true once
     * the view reads the table at all. With one, adds the columns it reads to the sink, and returns true once the sink
     * holds {@code *}.
     */
    private boolean walkReads(
            CairoEngine engine,
            ViewDefinition view,
            CharSequence tableName,
            @Nullable LowerCaseCharSequenceHashSet sink,
            LowerCaseCharSequenceHashSet visitedViews
    ) {
        if (!visitedViews.add(view.getViewToken().getDirName())) {
            return false;
        }
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = view.getDependencies();
        final LowerCaseCharSequenceHashSet columns = dependencies.get(tableName);
        if (columns != null && (sink == null || addReadColumns(columns, true, sink))) {
            return true;
        }
        final ObjList<CharSequence> names = dependencies.keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            final ViewDefinition innerView = innerView(engine, names.getQuick(i));
            if (innerView != null && walkReads(engine, innerView, tableName, sink, visitedViews)) {
                return true;
            }
        }
        return false;
    }
}
