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
import io.questdb.std.str.StringSink;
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
    private static final FiberLocal<ReadWalk> tlReadWalk = new FiberLocal<>(ReadWalk::new);
    private final ConcurrentHashMap<ViewDefinition> definitionsByTableDirName = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ViewDependencyList> dependentViewsByTableName = new ConcurrentHashMap<>(false);

    /**
     * Returns the number of times the walks of the calling thread or fiber have looked up whether a dependency of a
     * view is a view, see {@link #collectLentColumns} and {@link #readsTable}. Tests check with it the cost of the walks.
     */
    @TestOnly
    public static long getDependencyLookupCountForTesting() {
        return tlReadWalk.get().dependencyLookupCount;
    }

    /**
     * Returns the number of times the walks of {@link #collectLentColumns} on the calling thread or fiber have looked
     * up whether a view lends a column of the names, or copied a column a view lends into the sink. Tests check with
     * it the cost of the walks.
     */
    @TestOnly
    public static long getLentLookupCountForTesting() {
        return tlReadWalk.get().lentLookupCount;
    }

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
        collectLentColumns(engine, view, tableName, isReadOverridden, null, sink);
    }

    /**
     * Adds to the sink the columns of the table that the view lends to a read of the columns of the names, as
     * {@link #collectLentColumns(CairoEngine, ViewDefinition, CharSequence, boolean, LowerCaseCharSequenceHashSet)}
     * does, but ends the walk once the sink lends each of them, see {@link #isLent}. The sink then lends a column of
     * the names exactly when the complete set does, and can miss the columns the read does not name.
     *
     * @param columnNames the names of the columns of the table the read reads, or null for every column the view lends
     */
    public void collectLentColumns(
            CairoEngine engine,
            ViewDefinition view,
            CharSequence tableName,
            boolean isReadOverridden,
            @Nullable ReadOnlyObjList<CharSequence> columnNames,
            LowerCaseCharSequenceHashSet sink
    ) {
        if (isReadOverridden) {
            final LowerCaseCharSequenceHashSet columns = view.getDependencies().get(tableName);
            if (columns != null) {
                addReadColumns(columns, false, sink);
            }
            return;
        }
        final ReadWalk walk = startWalk();
        if (columnNames != null) {
            walk.lentLookupCount++;
            if (!sink.contains("*")) {
                walk.unlentNames.addAll(columnNames);
            }
        }
        walkReads(engine, view, tableName, columnNames, sink, walk);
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

    /**
     * The definition of the view of the name, or null when no view has it.
     */
    public @Nullable ViewDefinition getViewDefinition(CairoEngine engine, CharSequence viewName) {
        final TableToken token = engine.getTableTokenIfExists(viewName);
        return token != null && token.isView() ? getViewDefinition(token) : null;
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
        return walkReads(engine, view, tableName, null, null, startWalk());
    }

    public synchronized void removeView(TableToken viewToken) {
        final ViewDefinition viewDefinition = definitionsByTableDirName.remove(viewToken.getDirName());
        if (viewDefinition == null) {
            // view has been dropped concurrently
            return;
        }

        // the token of the entries: a rename can have changed it since the caller read its own
        updateDependencies(viewDefinition.getViewToken(), viewDefinition, REMOVE);
    }

    /**
     * Gives the view its new name after a rename. The definition is replaced, not changed: compiled queries hold it.
     * The views that read this one are kept under the name they read, so their entries stay.
     */
    public synchronized void updateToken(TableToken updatedToken) {
        final ViewDefinition currentDefinition = getViewDefinition(updatedToken);
        if (currentDefinition == null) {
            // view has been dropped concurrently
            return;
        }
        final ViewDefinition newDefinition = new ViewDefinition();
        newDefinition.init(
                updatedToken,
                currentDefinition.getViewSql(),
                currentDefinition.getDependencies(),
                currentDefinition.getFormatVersion(),
                currentDefinition.getSeqTxn(),
                currentDefinition.isAudited()
        );
        definitionsByTableDirName.put(updatedToken.getDirName(), newDefinition);
        updateDependencies(currentDefinition.getViewToken(), currentDefinition, REMOVE);
        updateDependencies(updatedToken, newDefinition, ADD);
    }

    /**
     * Replaces the definition of the view.
     *
     * @param requestedToken a token of the view; a rename can have changed the name since the caller read it
     * @return the current token of the view, or null when nothing was updated
     */
    public synchronized @Nullable TableToken updateView(
            TableToken requestedToken,
            @NotNull String viewSql,
            @NotNull LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies,
            int formatVersion,
            long seqTxn,
            BlockFileWriter blockFileWriter,
            Path path
    ) {
        final ViewDefinition currentDefinition = getViewDefinition(requestedToken);
        if (currentDefinition == null) {
            // view has been dropped concurrently
            return null;
        }
        if (seqTxn <= currentDefinition.getSeqTxn()) {
            // view has been updated to a higher txn, or called from primary wal apply job
            return null;
        }

        final TableToken viewToken = currentDefinition.getViewToken();
        final ViewDefinition newDefinition = new ViewDefinition();
        // A redefinition, by ALTER VIEW or CREATE OR REPLACE VIEW or the WAL replay of one,
        // carries the audit setting over: only CREATE VIEW decides it.
        newDefinition.init(viewToken, viewSql, dependencies, formatVersion, seqTxn, currentDefinition.isAudited());

        try (BlockFileWriter definitionWriter = blockFileWriter) {
            path.concat(viewToken).concat(ViewDefinition.VIEW_DEFINITION_FILE_NAME);
            definitionWriter.of(path.$());
            ViewDefinition.append(newDefinition, definitionWriter);
        }

        definitionsByTableDirName.put(viewToken.getDirName(), newDefinition);

        updateDependencies(viewToken, currentDefinition, REMOVE);
        updateDependencies(viewToken, newDefinition, ADD);
        return viewToken;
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

    /**
     * Whether the sink lends each column of the names. A walk only adds columns to the sink, and ends once it adds
     * {@code *}, so a name the sink lends stays lent to the end of the walk: the method skips the names before
     * {@link ReadWalk#firstUnlent}, which it found lent earlier in the walk, and looks up each name once per walk, and
     * the first one the sink does not lend once per call. A walk into a sink that holds {@code *} already starts with
     * every name lent, see {@link #collectLentColumns}.
     */
    private static boolean isEveryLent(LowerCaseCharSequenceHashSet sink, ReadWalk walk) {
        final ObjList<CharSequence> unlentNames = walk.unlentNames;
        final int n = unlentNames.size();
        while (walk.firstUnlent < n) {
            walk.lentLookupCount++;
            if (!sink.contains(unlentNames.getQuick(walk.firstUnlent))) {
                return false;
            }
            walk.firstUnlent++;
        }
        return true;
    }

    /**
     * Adds to the sink the columns of the names the dependency entry lends, as {@link #addReadColumns} with
     * isOtherReadLent true would, and returns whether the sink then lends each of the names. A view of a stack that
     * a later ALTER VIEW left behind can list many columns while few names remain unlent, and a view can list few
     * while many remain: the method looks up the names from {@link ReadWalk#firstUnlent} on in the entry when they
     * are fewer than its columns, and keeps those it does not lend, and copies the entry into the sink otherwise. Each
     * view then costs the smaller of its columns and the names left, so a stack whose outer views lend all but a few
     * of the names, or only a few of them, costs as many steps as the views and the names, not their product.
     */
    private static boolean lendNames(LowerCaseCharSequenceHashSet columns, LowerCaseCharSequenceHashSet sink, ReadWalk walk) {
        final ObjList<CharSequence> unlentNames = walk.unlentNames;
        final int firstUnlent = walk.firstUnlent;
        final int n = unlentNames.size();
        if (columns.size() <= n - firstUnlent) {
            walk.lentLookupCount += columns.size();
            return addReadColumns(columns, true, sink) || isEveryLent(sink, walk);
        }
        if (columns.contains("*") || columns.contains(ViewDefinition.OTHER_READ_WILDCARD)) {
            sink.add("*");
            return true;
        }
        final StringSink otherReadName = walk.otherReadName;
        int keptCount = firstUnlent;
        for (int i = firstUnlent; i < n; i++) {
            final CharSequence name = unlentNames.getQuick(i);
            walk.lentLookupCount++;
            boolean isLent = columns.contains(name);
            if (!isLent) {
                otherReadName.clear();
                otherReadName.put(ViewDefinition.OTHER_READ_COLUMN_PREFIX).put(name);
                isLent = columns.contains(otherReadName);
            }
            if (isLent) {
                sink.add(name);
            } else if (!sink.contains(name)) {
                unlentNames.setQuick(keptCount++, name);
            }
        }
        unlentNames.setPos(keptCount);
        return keptCount == firstUnlent;
    }

    private static ReadWalk startWalk() {
        final ReadWalk walk = tlReadWalk.get();
        walk.visitedViews.clear();
        walk.unlentNames.clear();
        walk.firstUnlent = 0;
        return walk;
    }

    @NotNull
    private ViewDependencyList getOrCreateDependentViews(CharSequence tableName) {
        return dependentViewsByTableName.computeIfAbsent(tableName, CREATE_DEPENDENCY_LIST);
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
     * holds {@code *}, or lends each column of the names when there are names.
     */
    private boolean walkReads(
            CairoEngine engine,
            ViewDefinition view,
            CharSequence tableName,
            @Nullable ReadOnlyObjList<CharSequence> columnNames,
            @Nullable LowerCaseCharSequenceHashSet sink,
            ReadWalk walk
    ) {
        if (!walk.visitedViews.add(view.getViewToken().getDirName())) {
            return false;
        }
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = view.getDependencies();
        final LowerCaseCharSequenceHashSet columns = dependencies.get(tableName);
        if (columns != null) {
            if (sink == null) {
                return true;
            }
            if (columnNames != null ? lendNames(columns, sink, walk) : addReadColumns(columns, true, sink)) {
                return true;
            }
        }
        final ObjList<CharSequence> names = dependencies.keys();
        for (int i = 0, n = names.size(); i < n; i++) {
            walk.dependencyLookupCount++;
            final ViewDefinition innerView = getViewDefinition(engine, names.getQuick(i));
            if (innerView != null && walkReads(engine, innerView, tableName, columnNames, sink, walk)) {
                return true;
            }
        }
        return false;
    }

    private static final class ReadWalk {
        final StringSink otherReadName = new StringSink();
        // the names the walk has not found lent at or after firstUnlent, in the order of the read
        final ObjList<CharSequence> unlentNames = new ObjList<>();
        final LowerCaseCharSequenceHashSet visitedViews = new LowerCaseCharSequenceHashSet();
        long dependencyLookupCount;
        int firstUnlent;
        long lentLookupCount;
    }
}
