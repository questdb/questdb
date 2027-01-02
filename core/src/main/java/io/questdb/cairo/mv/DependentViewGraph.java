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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRegistry;
import io.questdb.cairo.view.ViewDependencyList;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.FiberLocal;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.Mutable;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Holds mat view definitions and the dependency list shared across mat views and
 * live views. The class is named for its broader responsibility: ordering
 * dependents (mat views, live views) before their base tables for snapshot and
 * recovery flows. Mat-view-specific storage ({@link MatViewDefinition} cache)
 * still lives here; the same {@code dependentViewsByTableName} map is
 * generic-by-{@link TableToken}, so live views participate in ordering without
 * additional graph state.
 * <p>
 * This object is always in-use, even when mat views are disabled or the node is
 * a read-only replica.
 */
public class DependentViewGraph implements Mutable {
    private static final FiberLocal<LowerCaseCharSequenceHashSet> tlSeen = new FiberLocal<>(LowerCaseCharSequenceHashSet::new);
    private static final FiberLocal<ArrayDeque<CharSequence>> tlStack = new FiberLocal<>(ArrayDeque::new);
    private final Function<CharSequence, ViewDependencyList> createDependencyList;
    private final ConcurrentHashMap<MatViewDefinition> definitionsByTableDirName = new ConcurrentHashMap<>();
    // Note: this map is grow-only, i.e. keys are never removed.
    private final ConcurrentHashMap<ViewDependencyList> dependentViewsByTableName = new ConcurrentHashMap<>(false);
    private final AtomicInteger liveViewCount = new AtomicInteger();

    public DependentViewGraph() {
        this.createDependencyList = name -> new ViewDependencyList();
    }

    /**
     * Registers a live view as a dependent of {@code baseTableName} so
     * {@link #orderByDependentViews} sees the LV when ordering tables for
     * checkpoint/snapshot flows. Unlike {@link #addView(MatViewDefinition)},
     * this does not cache a definition - LV definitions live in
     * {@code LiveViewRegistry}. The graph only needs the LV's token to honor
     * the "dependents-before-bases" ordering rule.
     * <p>
     * Rejects circular dependencies via {@link #hasDependencyLoop} - the same
     * walk used for mat views, so a mixed mat/live chain catches loops that
     * cross view types.
     */
    public boolean addLiveView(@NotNull TableToken liveViewToken, @NotNull CharSequence baseTableName) {
        synchronized (this) {
            if (hasDependencyLoop(baseTableName, liveViewToken)) {
                throw CairoException.critical(0)
                        .put("circular dependency detected for live view [view=").put(liveViewToken.getTableName())
                        .put(", baseTable=").put(baseTableName)
                        .put(']');
            }
            final ViewDependencyList list = getOrCreateDependentViews(baseTableName);
            final ObjList<TableToken> dependents = list.lockForWrite();
            try {
                // Idempotent, like addView's putIfAbsent: CREATE, the boot loader and the
                // replica's reconstructLiveViewFiles all reach this for the same view.
                // removeLiveView drops the first match only, so a duplicate entry would
                // outlive the drop and keep the dead view in orderByDependentViews forever.
                for (int i = 0, n = dependents.size(); i < n; i++) {
                    if (Chars.equalsIgnoreCase(dependents.getQuick(i).getDirName(), liveViewToken.getDirName())) {
                        return false;
                    }
                }
                dependents.add(liveViewToken);
                liveViewCount.incrementAndGet();
            } finally {
                list.unlockAfterWrite();
            }
        }
        return true;
    }

    /**
     * Registers a new materialized view, refusing one that would close a dependency loop, as CREATE MATERIALIZED VIEW
     * does. A refused view keeps its definition in the graph without an edge; the caller drops the view.
     *
     * @return false when the graph already holds the view
     */
    public boolean addView(MatViewDefinition viewDefinition) {
        return addView(viewDefinition, false);
    }

    /**
     * Registers a materialized view. With {@code isLoopTolerant} set, a view on a dependency loop keeps its edge, for
     * the caller to mark the view invalid, see {@link #isOnDependencyLoop(MatViewDefinition)}: the views that the
     * startup load, a rebase and a replica register exist already, and two concurrent base changes of
     * {@code ALTER MATERIALIZED VIEW ... WITH BASE} can leave them on a loop. Without it, a loop is refused, as CREATE
     * refuses it.
     *
     * @return false when the graph already holds the view
     */
    public boolean addView(MatViewDefinition viewDefinition, boolean isLoopTolerant) {
        final TableToken viewToken = viewDefinition.getMatViewToken();
        synchronized (this) {
            final MatViewDefinition prevDefinition = definitionsByTableDirName.putIfAbsent(viewToken.getDirName(), viewDefinition);
            // WAL table directories are unique, so we don't expect previous value
            if (prevDefinition != null) {
                return false;
            }
            if (!isLoopTolerant && hasDependencyLoop(viewDefinition.getBaseTableName(), viewToken)) {
                throw CairoException.critical(0)
                        .put("circular dependency detected for materialized view [view=").put(viewToken.getTableName())
                        .put(", baseTable=").put(viewDefinition.getBaseTableName())
                        .put(']');
            }
            final ViewDependencyList list = getOrCreateDependentViews(viewDefinition.getBaseTableName());
            final ObjList<TableToken> matViews = list.lockForWrite();
            try {
                matViews.add(viewToken);
            } finally {
                list.unlockAfterWrite();
            }
        }
        return true;
    }

    @TestOnly
    @Override
    public void clear() {
        synchronized (this) {
            definitionsByTableDirName.clear();
            dependentViewsByTableName.clear();
            liveViewCount.set(0);
        }
    }

    public void getDependentViews(TableToken baseTableToken, ObjList<TableToken> sink) {
        final ViewDependencyList list = getOrCreateDependentViews(baseTableToken.getTableName());
        final ReadOnlyObjList<TableToken> matViews = list.lockForRead();
        try {
            sink.addAll(matViews);
        } finally {
            list.unlockAfterRead();
        }
    }

    /**
     * Collects every view that depends on {@code baseTableToken} either by its current table name
     * or by its stable table id (catching views whose base table was renamed away and may be
     * renamed back before {@code REFRESH MATERIALIZED VIEW ... RESUME}).
     */
    public void getDependentViewsByNameOrBaseTableId(
            @NotNull TableToken baseTableToken,
            @Nullable MatViewStateStore matViewStateStore,
            @Nullable LiveViewRegistry liveViewRegistry,
            @NotNull ObjList<TableToken> sink
    ) {
        final ViewDependencyList list = dependentViewsByTableName.get(baseTableToken.getTableName());
        if (list != null) {
            final ReadOnlyObjList<TableToken> views = list.lockForRead();
            try {
                sink.addAll(views);
            } finally {
                list.unlockAfterRead();
            }
        }
        final int baseTableId = baseTableToken.getTableId();
        if (matViewStateStore != null && !definitionsByTableDirName.isEmpty()) {
            for (MatViewDefinition def : definitionsByTableDirName.values()) {
                final TableToken viewToken = def.getMatViewToken();
                final MatViewState state = matViewStateStore.getViewState(viewToken);
                if (state != null
                        && !state.isDropped()
                        && state.getBaseTableId() != MatViewState.BASE_TABLE_ID_UNKNOWN
                        && state.getBaseTableId() == baseTableId) {
                    addUniqueByDirName(sink, viewToken);
                }
            }
        }
        if (liveViewRegistry != null && liveViewCount.get() > 0) {
            final ObjList<LiveViewInstance> liveViews = new ObjList<>();
            liveViewRegistry.getViews(liveViews);
            for (int i = 0, n = liveViews.size(); i < n; i++) {
                final LiveViewInstance instance = liveViews.getQuick(i);
                final LiveViewDefinition def = instance.getDefinition();
                if (def != null) {
                    final TableToken lvBase = def.getBaseTableToken();
                    if (lvBase != null && lvBase.getTableId() == baseTableId) {
                        addUniqueByDirName(sink, instance.getLiveViewToken());
                    }
                }
            }
        }
    }

    /**
     * Returns true when any materialized or live view references {@code baseTableToken} either
     * by its current name or by its stable table id (across {@code RENAME TABLE}).
     */
    public boolean hasDependentViews(
            @NotNull TableToken baseTableToken,
            @Nullable MatViewStateStore matViewStateStore,
            @Nullable LiveViewRegistry liveViewRegistry
    ) {
        final ViewDependencyList list = dependentViewsByTableName.get(baseTableToken.getTableName());
        if (list != null) {
            final ReadOnlyObjList<TableToken> views = list.lockForRead();
            try {
                if (views.size() > 0) {
                    return true;
                }
            } finally {
                list.unlockAfterRead();
            }
        }
        final int baseTableId = baseTableToken.getTableId();
        if (matViewStateStore != null && !definitionsByTableDirName.isEmpty()) {
            for (MatViewDefinition def : definitionsByTableDirName.values()) {
                final MatViewState state = matViewStateStore.getViewState(def.getMatViewToken());
                if (state != null
                        && !state.isDropped()
                        && state.getBaseTableId() != MatViewState.BASE_TABLE_ID_UNKNOWN
                        && state.getBaseTableId() == baseTableId) {
                    return true;
                }
            }
        }
        if (liveViewRegistry != null && liveViewCount.get() > 0) {
            final ObjList<LiveViewInstance> liveViews = new ObjList<>();
            liveViewRegistry.getViews(liveViews);
            for (int i = 0, n = liveViews.size(); i < n; i++) {
                final LiveViewInstance instance = liveViews.getQuick(i);
                final LiveViewDefinition def = instance.getDefinition();
                if (def != null) {
                    final TableToken lvBase = def.getBaseTableToken();
                    if (lvBase != null && lvBase.getTableId() == baseTableId) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    public MatViewDefinition getViewDefinition(TableToken matViewToken) {
        return definitionsByTableDirName.get(matViewToken.getDirName());
    }

    /**
     * Returns true when the view's base table, followed through the bases of materialized views, leads back to the
     * view, or when the graph would hold such a loop once the view's edge from that base table were added. RESUME and
     * REFRESH ... FULL refuse such a view, and ALTER MATERIALIZED VIEW ... WITH BASE a base that closes a loop.
     */
    public boolean isOnDependencyLoop(@NotNull CharSequence baseTableName, @NotNull TableToken viewToken) {
        synchronized (this) {
            return hasDependencyLoop(baseTableName, viewToken);
        }
    }

    /**
     * Returns true when the view lies on a dependency loop, see {@link #isOnDependencyLoop(CharSequence, TableToken)}.
     */
    public boolean isOnDependencyLoop(@NotNull MatViewDefinition viewDefinition) {
        return isOnDependencyLoop(viewDefinition.getBaseTableName(), viewDefinition.getMatViewToken());
    }

    public void getViews(ObjList<TableToken> sink) {
        for (MatViewDefinition viewDefinition : definitionsByTableDirName.values()) {
            sink.add(viewDefinition.getMatViewToken());
        }
    }

    /**
     * Writes all table tokens to the destination list in order, so that dependent materialized views
     * go first followed by their base tables (or materialized views).
     * <p>
     * This is used for checkpoints: we want to first take a snapshot of a mat view and only then
     * take a snapshot its base table. That's to prevent situation when a checkpoint contains
     * mat view refreshed with "ghost" base table data that is newer than what's in the checkpoint.
     *
     * @param tables      source set of all table tokens
     * @param orderedSink destination list
     */
    public void orderByDependentViews(ObjHashSet<TableToken> tables, ObjList<TableToken> orderedSink) {
        orderedSink.clear();
        ObjHashSet<TableToken> seen = new ObjHashSet<>();
        ObjHashSet<TableToken> visiting = new ObjHashSet<>();
        ArrayDeque<TableToken> stack = new ArrayDeque<>();
        for (int i = 0, n = tables.size(); i < n; i++) {
            TableToken token = tables.get(i);
            if (!seen.contains(token)) {
                orderByDependentViews(token, seen, visiting, stack, orderedSink);
            }
        }
    }

    /**
     * Removes a live view from its base's dependent list. Idempotent - a
     * missing entry is silently ignored, mirroring the mat-view path.
     */
    public void removeLiveView(@NotNull TableToken liveViewToken, @NotNull CharSequence baseTableName) {
        synchronized (this) {
            final ViewDependencyList dependents = dependentViewsByTableName.get(baseTableName);
            if (dependents == null) {
                return;
            }
            final ObjList<TableToken> list = dependents.lockForWrite();
            try {
                for (int i = 0, n = list.size(); i < n; i++) {
                    if (list.get(i).equals(liveViewToken)) {
                        list.remove(i);
                        liveViewCount.decrementAndGet();
                        break;
                    }
                }
            } finally {
                dependents.unlockAfterWrite();
            }
        }
    }

    public void removeView(TableToken viewToken) {
        synchronized (this) {
            final MatViewDefinition viewDefinition = definitionsByTableDirName.remove(viewToken.getDirName());
            if (viewDefinition != null) {
                final CharSequence baseTableName = viewDefinition.getBaseTableName();
                final ViewDependencyList dependentViews = dependentViewsByTableName.get(baseTableName);
                if (dependentViews != null) {
                    final ObjList<TableToken> matViews = dependentViews.lockForWrite();
                    try {
                        for (int i = 0, n = matViews.size(); i < n; i++) {
                            final TableToken matView = matViews.get(i);
                            if (Chars.equalsIgnoreCase(matView.getDirName(), viewToken.getDirName())) {
                                matViews.remove(i);
                                break;
                            }
                        }
                    } finally {
                        dependentViews.unlockAfterWrite();
                    }
                }
            }
        }
    }

    /**
     * Swaps a renamed live view's token in its base's dependent list. The graph caches no LV
     * definition (see {@link #addLiveView}), so the base table name comes from the caller.
     * {@link TableToken#equals} compares the table name too, so a list entry left on the old
     * name would make {@link #removeLiveView} silently miss on a later drop and leave the LV
     * dangling in {@link #orderByDependentViews} forever. Idempotent - a missing entry is
     * ignored, mirroring the mat-view path.
     */
    public void updateLiveViewToken(@NotNull TableToken updatedToken, @NotNull CharSequence baseTableName) {
        synchronized (this) {
            final ViewDependencyList dependents = dependentViewsByTableName.get(baseTableName);
            if (dependents == null) {
                return;
            }
            final ObjList<TableToken> list = dependents.lockForWrite();
            try {
                for (int i = 0, n = list.size(); i < n; i++) {
                    if (Chars.equalsIgnoreCase(list.get(i).getDirName(), updatedToken.getDirName())) {
                        list.set(i, updatedToken);
                        return;
                    }
                }
            } finally {
                dependents.unlockAfterWrite();
            }
        }
    }

    public void updateToken(TableToken updatedToken) {
        synchronized (this) {
            final MatViewDefinition viewDefinition = definitionsByTableDirName.get(updatedToken.getDirName());
            if (viewDefinition != null) {
                viewDefinition.updateToken(updatedToken);
                ViewDependencyList viewList = dependentViewsByTableName.get(viewDefinition.getBaseTableName());
                if (viewList != null) {
                    var matViews = viewList.lockForWrite();
                    try {
                        for (int i = 0, n = matViews.size(); i < n; i++) {
                            if (Chars.equalsIgnoreCase(matViews.get(i).getDirName(), updatedToken.getDirName())) {
                                matViews.set(i, updatedToken);
                                return;
                            }
                        }
                    } finally {
                        viewList.unlockAfterWrite();
                    }
                }
            }
        }
    }

    /**
     * Replaces the view's definition. When the new definition names another base table, as after
     * {@code ALTER MATERIALIZED VIEW ... WITH BASE}, the view's edge moves from the old base table to the new one, also
     * when it closes a dependency loop: the statement checked the loop, and refusing it here, on apply, would leave the
     * nodes that apply other tables' WALs in another order with different definitions.
     */
    public void updateViewDefinition(@NotNull TableToken viewToken, @NotNull MatViewDefinition newDefinition) {
        synchronized (this) {
            final MatViewDefinition oldDefinition = definitionsByTableDirName.replace(viewToken.getDirName(), newDefinition);
            if (oldDefinition == null) {
                throw CairoException.nonCritical().put("previous view definition was not found: ").put(viewToken.getTableName());
            }
            if (!Chars.equalsIgnoreCase(oldDefinition.getBaseTableName(), newDefinition.getBaseTableName())) {
                final ViewDependencyList oldDependents = getOrCreateDependentViews(oldDefinition.getBaseTableName());
                final ObjList<TableToken> oldMatViews = oldDependents.lockForWrite();
                try {
                    final String dirName = oldDefinition.getMatViewToken().getDirName();
                    for (int i = 0, n = oldMatViews.size(); i < n; i++) {
                        if (Chars.equalsIgnoreCase(oldMatViews.get(i).getDirName(), dirName)) {
                            oldMatViews.remove(i);
                            break;
                        }
                    }
                } finally {
                    oldDependents.unlockAfterWrite();
                }
                final ViewDependencyList newDependents = getOrCreateDependentViews(newDefinition.getBaseTableName());
                final ObjList<TableToken> matViews = newDependents.lockForWrite();
                try {
                    matViews.add(newDefinition.getMatViewToken());
                } finally {
                    newDependents.unlockAfterWrite();
                }
            }
        }
    }

    private static void addUniqueByDirName(ObjList<TableToken> sink, TableToken token) {
        final String dirName = token.getDirName();
        for (int i = 0, n = sink.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(sink.getQuick(i).getDirName(), dirName)) {
                return;
            }
        }
        sink.add(token);
    }

    @NotNull
    private ViewDependencyList getOrCreateDependentViews(CharSequence baseTableName) {
        return dependentViewsByTableName.computeIfAbsent(baseTableName, createDependencyList);
    }

    private boolean hasDependencyLoop(CharSequence baseTableName, TableToken newMatViewToken) {
        LowerCaseCharSequenceHashSet seen = tlSeen.get();
        ArrayDeque<CharSequence> stack = tlStack.get();

        seen.clear();
        stack.clear();

        if (Chars.equalsIgnoreCase(baseTableName, newMatViewToken.getTableName())) {
            return true; // Self-loop
        }

        stack.push(newMatViewToken.getTableName());

        while (!stack.isEmpty()) {
            CharSequence currentTableName = stack.pop();
            if (!seen.add(currentTableName)) {
                continue;
            }

            ViewDependencyList dependentViews = dependentViewsByTableName.get(currentTableName);
            if (dependentViews != null) {
                ReadOnlyObjList<TableToken> matViews = dependentViews.lockForRead();
                try {
                    for (int i = 0, n = matViews.size(); i < n; i++) {
                        TableToken matView = matViews.get(i);
                        if (Chars.equalsIgnoreCase(matView.getTableName(), baseTableName)) {
                            return true; // Cycle detected
                        }
                        stack.push(matView.getTableName());
                    }
                } finally {
                    dependentViews.unlockAfterRead();
                }
            }
        }
        return false;
    }

    // A depth-first walk that emits each table after its dependents. The tables it is still walking the dependents of
    // count as done when the walk meets them again: on a dependency loop, which two concurrent base changes of ALTER
    // MATERIALIZED VIEW ... WITH BASE can close, the walk would otherwise push the loop's tables forever.
    private void orderByDependentViews(
            TableToken current,
            ObjHashSet<TableToken> seen,
            ObjHashSet<TableToken> visiting,
            ArrayDeque<TableToken> stack,
            ObjList<TableToken> sink
    ) {
        stack.push(current);
        while (!stack.isEmpty()) {
            TableToken top = stack.peek();
            if (!seen.contains(top)) {
                ViewDependencyList list = dependentViewsByTableName.get(top.getTableName());
                if (list == null) {
                    sink.add(top);
                    seen.add(top);
                    stack.pop();
                } else {
                    visiting.add(top);
                    boolean allDependentSeen = true;
                    ReadOnlyObjList<TableToken> views = list.lockForRead();
                    try {
                        for (int i = 0, n = views.size(); i < n; i++) {
                            TableToken view = views.get(i);
                            if (!seen.contains(view) && !visiting.contains(view)) {
                                stack.push(view);
                                allDependentSeen = false;
                            }
                        }
                    } finally {
                        list.unlockAfterRead();
                    }
                    if (allDependentSeen) {
                        sink.add(top);
                        seen.add(top);
                        visiting.remove(top);
                        stack.pop();
                    }
                }
            } else {
                stack.pop();
            }
        }
    }
}
