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
package io.questdb.griffin.model;

import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Logical selection state for one physical-generation attempt. Snapshots never enter
 * codegen and own no factories. LIMIT/advice keep their optimizer-established identity;
 * only their implementation markers belong to a physical generation.
 */
public final class QueryModelGenerationState implements Mutable {
    private final IdentityHashMap<IQueryModel, Integer> active = new IdentityHashMap<>();
    private final IdentityHashMap<Object, ObjList<Object>> graph = new IdentityHashMap<>();
    private final IdentityHashMap<ExpressionNode, Boolean> markers = new IdentityHashMap<>();
    private final ObjList<IQueryModel> scopes = new ObjList<>();
    private final IdentityHashMap<IQueryModel, Selection> selections = new IdentityHashMap<>();
    private int discoveryCount;
    private boolean isReady;
    private int preparationCount;
    private Consumer<IQueryModel> preparationHook;
    private int workingCopyCount;

    public void begin(IQueryModel root, ObjectPool<ExpressionNode> pool) {
        clear();
        try {
            boolean hasSharing = discover(root);
            if (!hasSharing) {
                graph.clear();
                return;
            }
            IdentityHashMap<ExpressionNode, ExpressionNode> copies = new IdentityHashMap<>();
            for (Object node : graph.keySet()) {
                if (node instanceof IQueryModel model) {
                    selections.put(model, new Selection(model, copies));
                    saveMarker(model.getLimitLo());
                    saveMarker(model.getLimitHi());
                    saveMarker(model.getLimitAdviceLo());
                    saveMarker(model.getLimitAdviceHi());
                }
            }
            prepare(root, pool, false);
            scopes.add(unwrap(root));
            isReady = true;
        } catch (Throwable th) {
            clear();
            throw th;
        }
    }

    @Override
    public void clear() {
        active.clear();
        graph.clear();
        markers.clear();
        scopes.clear();
        selections.clear();
        isReady = false;
        discoveryCount = preparationCount = workingCopyCount = 0;
    }

    public void enterModel(IQueryModel model) {
        if (isReady) {
            model = unwrap(model);
            active.put(model, active.getOrDefault(model, 0) + 1);
        }
    }

    /**
     * Returns whether the caller must close a newly prepared scope.
     */
    public boolean enterRegion(IQueryModel root, ObjectPool<ExpressionNode> pool) {
        return enterRegion(root, pool, false);
    }

    /**
     * Prepares one set operand, excluding its next-UNION edge but retaining nested UNIONs.
     * Returns whether the caller must close a newly prepared scope.
     */
    public boolean enterUnionBranch(IQueryModel root, ObjectPool<ExpressionNode> pool) {
        return enterRegion(root, pool, true);
    }

    public void exitModel(IQueryModel model) {
        if (isReady) {
            model = unwrap(model);
            int count = active.get(model);
            if (count == 1) {
                active.remove(model);
            } else {
                active.put(model, count - 1);
            }
        }
    }

    public void exitRegion(boolean hasEntered) {
        if (hasEntered) {
            scopes.popLast();
        }
    }

    @TestOnly
    public int getDiscoveryCount() {
        return discoveryCount;
    }

    @TestOnly
    public int getPreparationCount() {
        return preparationCount;
    }

    @TestOnly
    public int getRetainedNodeCount() {
        return graph.size() + selections.size() + markers.size() + active.size() + scopes.size();
    }

    @TestOnly
    public int getWorkingCopyCount() {
        return workingCopyCount;
    }

    public boolean isReady() {
        return isReady;
    }

    @TestOnly
    public void setPreparationHook(Consumer<IQueryModel> hook) {
        preparationHook = hook;
    }

    private static void add(ObjList<Object> edges, Object node) {
        if (node != null) {
            edges.add(node instanceof IQueryModel model ? unwrap(model) : node);
        }
    }

    private static boolean addColumns(
            ObjList<Object> edges,
            ObjList<QueryColumn> columns,
            @Nullable ObjList<ExpressionNode> pending,
            boolean scanAllColumns
    ) {
        boolean hasRecompiledSubQuery = false;
        for (int i = 0; i < columns.size(); i++) {
            QueryColumn column = columns.getQuick(i);
            final ExpressionNode ast = column.getAst();
            add(edges, ast);
            if (column instanceof WindowExpression window) {
                if (ast == null || ast.windowExpression != window) {
                    addWindow(edges, window);
                }
                if (pending != null) {
                    hasRecompiledSubQuery |= containsSubQuery(ast, window, pending);
                }
            } else if (scanAllColumns && pending != null) {
                hasRecompiledSubQuery |= containsSubQuery(ast, null, pending);
            }
        }
        return hasRecompiledSubQuery;
    }

    private static void addExpressions(ObjList<Object> edges, ObjList<ExpressionNode> expressions) {
        if (expressions != null) {
            for (int i = 0; i < expressions.size(); i++) {
                add(edges, expressions.getQuick(i));
            }
        }
    }

    private static boolean addModelEdges(IQueryModel model, ObjList<Object> edges, @Nullable ObjList<ExpressionNode> windowArguments) {
        boolean hasSharing = model.hasSharedRefs()
                || model.getNestedModel() instanceof QueryModelWrapper
                || model.getUnionModel() instanceof QueryModelWrapper
                || model.getUpdateTableModel() instanceof QueryModelWrapper;
        add(edges, model.getNestedModel());
        add(edges, model.getUnionModel());
        add(edges, model.getUpdateTableModel());
        for (int i = 1; i < model.getJoinModels().size(); i++) {
            IQueryModel child = model.getJoinModels().getQuick(i);
            hasSharing |= child instanceof QueryModelWrapper;
            add(edges, child);
        }
        // Window generation may compile an argument once for its streaming probe and
        // again for the cached layout, and SAMPLE BY generation may compile columns once
        // for its streaming path and again on fallback or FILL(LINEAR) interpolation.
        // Restore sub-query predicates on the second pass just as for explicitly shared models.
        final boolean isRecompilingColumns = model.getSampleBy() != null;
        hasSharing |= addColumns(edges, model.getBottomUpColumns(), windowArguments, isRecompilingColumns);
        hasSharing |= addColumns(edges, model.getTopDownColumns(), windowArguments, isRecompilingColumns);
        addExpressions(edges, model.getExpressionModels());
        addExpressions(edges, model.getLatestBy());
        addExpressions(edges, model.getOrderBy());
        addExpressions(edges, model.getOrderByAdvice());
        addExpressions(edges, model.getGroupBy());
        addExpressions(edges, model.getJoinColumns());
        addExpressions(edges, model.getUpdateExpressions());
        addExpressions(edges, model.getUnnestExpressions());
        addExpressions(edges, model.getSampleByFill());
        addExpressions(edges, model.getFillValues());
        add(edges, model.getWhereClause());
        add(edges, model.getBackupWhereClause());
        add(edges, model.getConditionalScanFilter());
        add(edges, model.getPostJoinWhereClause());
        add(edges, model.getConstWhereClause());
        add(edges, model.getOuterJoinExpressionClause());
        add(edges, model.getJoinCriteria());
        add(edges, model.getLimitLo());
        add(edges, model.getLimitHi());
        add(edges, model.getLimitAdviceLo());
        add(edges, model.getLimitAdviceHi());
        add(edges, model.getTableNameExpr());
        add(edges, model.getTimestamp());
        add(edges, model.getSampleBy());
        add(edges, model.getSampleByFrom());
        add(edges, model.getSampleByTo());
        add(edges, model.getSampleByOffset());
        add(edges, model.getSampleByTimezoneName());
        add(edges, model.getSubsample());
        add(edges, model.getFillFrom());
        add(edges, model.getFillTo());
        add(edges, model.getFillStride());
        add(edges, model.getFillOffset());
        add(edges, model.getFillTimezoneName());
        add(edges, model.getAsOfJoinTolerance());
        add(edges, model.getLateralCountCoalesceGuard());
        WindowJoinContext windowJoin = model.getWindowJoinContext();
        if (windowJoin != null) {
            add(edges, windowJoin.getLoExpr());
            add(edges, windowJoin.getHiExpr());
        }
        return hasSharing;
    }

    private static void addWindow(ObjList<Object> edges, WindowExpression window) {
        if (window != null) {
            addExpressions(edges, window.getPartitionBy());
            addExpressions(edges, window.getOrderBy());
            add(edges, window.getRowsLoExpr());
            add(edges, window.getRowsHiExpr());
            add(edges, window.getAnchorExpression());
            add(edges, window.getPendingSubsample());
        }
    }

    private static boolean containsSubQuery(
            @Nullable ExpressionNode expression,
            @Nullable WindowExpression window,
            ObjList<ExpressionNode> pending
    ) {
        pending.clear();
        pending.add(expression);
        if (window != null && (expression == null || expression.windowExpression != window)) {
            enqueueWindow(pending, window);
        }
        while (pending.size() > 0) {
            ExpressionNode node = pending.popLast();
            if (node == null) {
                continue;
            }
            if (node.queryModel != null) {
                return true;
            }
            pending.add(node.lhs);
            pending.add(node.rhs);
            pending.addAll(node.args);
            enqueueWindow(pending, node.windowExpression);
        }
        return false;
    }

    private static void enqueueWindow(ObjList<ExpressionNode> pending, @Nullable WindowExpression window) {
        if (window != null) {
            pending.addAll(window.getPartitionBy());
            pending.addAll(window.getOrderBy());
            pending.add(window.getRowsLoExpr());
            pending.add(window.getRowsHiExpr());
            pending.add(window.getAnchorExpression());
            pending.add(window.getPendingSubsample());
        }
    }

    private static ExpressionNode copy(ExpressionNode node, IdentityHashMap<ExpressionNode, ExpressionNode> memo, ObjectPool<ExpressionNode> pool) {
        if (node == null) {
            return null;
        }
        ExpressionNode result = memo.get(node);
        if (result == null) {
            result = pool == null ? ExpressionNode.FACTORY.newInstance() : pool.next();
            result.copyFrom(node);
            result.implemented = node.implemented;
            memo.put(node, result);
            result.lhs = copy(node.lhs, memo, pool);
            result.rhs = copy(node.rhs, memo, pool);
            for (int i = 0; i < node.args.size(); i++) {
                result.args.setQuick(i, copy(node.args.getQuick(i), memo, pool));
            }
        }
        return result;
    }

    private static void saveMarker(IdentityHashMap<ExpressionNode, Boolean> markers, ExpressionNode node) {
        if (node != null) {
            markers.put(node, node.implemented);
        }
    }

    private static IQueryModel unwrap(IQueryModel model) {
        return model instanceof QueryModelWrapper wrapper ? wrapper.getDelegate() : model;
    }

    private boolean discover(IQueryModel root) {
        boolean hasSharing = root instanceof QueryModelWrapper;
        ObjList<Object> pending = new ObjList<>();
        ObjList<ExpressionNode> windowArguments = new ObjList<>();
        add(pending, root);
        while (pending.size() > 0) {
            Object node = pending.popLast();
            if (graph.containsKey(node)) {
                continue;
            }
            discoveryCount++;
            ObjList<Object> edges = new ObjList<>();
            graph.put(node, edges);
            if (node instanceof IQueryModel model) {
                hasSharing |= addModelEdges(model, edges, windowArguments);
            } else if (node instanceof ExpressionNode expression) {
                hasSharing |= expression.queryModel instanceof QueryModelWrapper;
                add(edges, expression.queryModel);
                add(edges, expression.lhs);
                add(edges, expression.rhs);
                addExpressions(edges, expression.args);
                addWindow(edges, expression.windowExpression);
            }
            pending.addAll(edges);
        }
        return hasSharing;
    }

    private boolean enterRegion(IQueryModel root, ObjectPool<ExpressionNode> pool, boolean isUnionBranch) {
        root = unwrap(root);
        if (!isReady || !selections.containsKey(root) || active.containsKey(root)
                || (scopes.size() > 0 && scopes.getLast() == root)) {
            return false;
        }
        prepare(root, pool, isUnionBranch);
        scopes.add(root);
        return true;
    }

    private void prepare(IQueryModel root, ObjectPool<ExpressionNode> pool, boolean isUnionBranch) {
        if (preparationHook != null) {
            preparationHook.accept(unwrap(root));
        }
        IQueryModel unionModel = isUnionBranch ? unwrap(root.getUnionModel()) : null;
        IdentityHashMap<Object, Boolean> visited = new IdentityHashMap<>();
        IdentityHashMap<ExpressionNode, ExpressionNode> copies = new IdentityHashMap<>();
        ObjList<Object> pending = new ObjList<>();
        add(pending, root);
        while (pending.size() > 0) {
            Object node = pending.popLast();
            if (visited.put(node, Boolean.TRUE) != null) {
                continue;
            }
            if (node instanceof IQueryModel model) {
                if (active.containsKey(model)) {
                    continue;
                }
                Selection selection = selections.get(model);
                if (selection != null) {
                    selection.apply(model, copies, pool);
                    resetMarker(model.getLimitLo());
                    resetMarker(model.getLimitHi());
                    resetMarker(model.getLimitAdviceLo());
                    resetMarker(model.getLimitAdviceHi());
                }
            }
            ObjList<Object> edges = graph.get(node);
            if (edges != null) {
                if (node == root && unionModel != null) {
                    for (int i = 0; i < edges.size(); i++) {
                        Object edge = edges.getQuick(i);
                        if (edge == unionModel) {
                            // Skip one edge, not the model: another child may share its delegate.
                            unionModel = null;
                        } else {
                            pending.add(edge);
                        }
                    }
                } else {
                    pending.addAll(edges);
                }
            }
        }
        preparationCount += visited.size();
        workingCopyCount += copies.size();
    }

    private void resetMarker(ExpressionNode node) {
        Boolean value = markers.get(node);
        if (value != null) {
            node.implemented = value;
        }
    }

    private void saveMarker(ExpressionNode node) {
        saveMarker(markers, node);
    }

    /**
     * Scoped snapshot of the logical selection state of one or more sub-query models.
     * Used around speculative compilations (such as symbol pattern index bailout or
     * speculative scalar timestamp-bound extraction) so a fallback compile sees the exact
     * pre-codegen WHERE, LATEST ON, post-join, and LIMIT marker state without activating
     * full-query generation state for unrelated paths.
     */
    public static final class Snapshot {
        private final IdentityHashMap<ExpressionNode, Boolean> markers = new IdentityHashMap<>();
        private final IdentityHashMap<IQueryModel, Selection> selections = new IdentityHashMap<>();

        private Snapshot() {
        }

        public static @Nullable Snapshot captureModel(@Nullable IQueryModel root) {
            if (root == null) {
                return null;
            }
            ObjList<Object> pending = new ObjList<>();
            add(pending, root);
            return captureFrom(pending);
        }

        public static @Nullable Snapshot captureSubQueries(@Nullable ExpressionNode root) {
            if (root == null) {
                return null;
            }
            ObjList<ExpressionNode> exprPending = new ObjList<>();
            ObjList<Object> modelPending = new ObjList<>();
            exprPending.add(root);
            while (exprPending.size() > 0) {
                ExpressionNode node = exprPending.popLast();
                if (node == null) {
                    continue;
                }
                if (node.queryModel != null) {
                    add(modelPending, node.queryModel);
                }
                exprPending.add(node.lhs);
                exprPending.add(node.rhs);
                exprPending.addAll(node.args);
                enqueueWindow(exprPending, node.windowExpression);
            }
            if (modelPending.size() == 0) {
                return null;
            }
            return captureFrom(modelPending);
        }

        public void restore(ObjectPool<ExpressionNode> pool) {
            IdentityHashMap<ExpressionNode, ExpressionNode> copies = new IdentityHashMap<>();
            for (Map.Entry<IQueryModel, Selection> entry : selections.entrySet()) {
                entry.getValue().apply(entry.getKey(), copies, pool);
            }
            for (Map.Entry<ExpressionNode, Boolean> entry : markers.entrySet()) {
                entry.getKey().implemented = entry.getValue();
            }
        }

        private static Snapshot captureFrom(ObjList<Object> pending) {
            Snapshot snapshot = new Snapshot();
            IdentityHashMap<Object, Boolean> visited = new IdentityHashMap<>();
            IdentityHashMap<ExpressionNode, ExpressionNode> copies = new IdentityHashMap<>();
            while (pending.size() > 0) {
                Object node = pending.popLast();
                if (visited.put(node, Boolean.TRUE) != null) {
                    continue;
                }
                if (node instanceof IQueryModel model) {
                    snapshot.selections.put(model, new Selection(model, copies));
                    saveMarker(snapshot.markers, model.getLimitLo());
                    saveMarker(snapshot.markers, model.getLimitHi());
                    saveMarker(snapshot.markers, model.getLimitAdviceLo());
                    saveMarker(snapshot.markers, model.getLimitAdviceHi());
                    addModelEdges(model, pending, null);
                } else if (node instanceof ExpressionNode expression) {
                    add(pending, expression.queryModel);
                    add(pending, expression.lhs);
                    add(pending, expression.rhs);
                    addExpressions(pending, expression.args);
                    addWindow(pending, expression.windowExpression);
                }
            }
            return snapshot;
        }
    }

    private static final class Selection {
        private final ExpressionNode backupWhere;
        private final ExpressionNode conditionalScanFilter;
        private final int conditionalScanMaxWhereOrder;
        private final int conditionalScanMinWhereOrder;
        private final ExpressionNode constWhere;
        private final boolean isConditionalNullExtensionMatched;
        private final boolean isSkipped;
        private final ObjList<ExpressionNode> latestBy = new ObjList<>();
        private final ExpressionNode outerJoin;
        private final ExpressionNode postJoinWhere;
        private final ExpressionNode where;

        private Selection(IQueryModel model, IdentityHashMap<ExpressionNode, ExpressionNode> copies) {
            where = copy(model.getWhereClause(), copies, null);
            backupWhere = copy(model.getBackupWhereClause(), copies, null);
            conditionalScanFilter = copy(model.getConditionalScanFilter(), copies, null);
            conditionalScanMinWhereOrder = model.getConditionalScanMinWhereOrder();
            conditionalScanMaxWhereOrder = model.getConditionalScanMaxWhereOrder();
            isConditionalNullExtensionMatched = model.isConditionalNullExtensionMatched();
            constWhere = copy(model.getConstWhereClause(), copies, null);
            postJoinWhere = copy(model.getPostJoinWhereClause(), copies, null);
            outerJoin = copy(model.getOuterJoinExpressionClause(), copies, null);
            isSkipped = model.isSkipped();
            for (int i = 0; i < model.getLatestBy().size(); i++) {
                latestBy.add(copy(model.getLatestBy().getQuick(i), copies, null));
            }
        }

        private void apply(IQueryModel model, IdentityHashMap<ExpressionNode, ExpressionNode> copies, ObjectPool<ExpressionNode> pool) {
            model.setWhereClause(copy(where, copies, pool));
            model.setBackupWhereClause(copy(backupWhere, copies, pool));
            model.setConditionalScanFilter(copy(conditionalScanFilter, copies, pool));
            model.setConditionalScanWhereOrder(conditionalScanMinWhereOrder, conditionalScanMaxWhereOrder);
            model.setConditionalNullExtensionMatched(isConditionalNullExtensionMatched);
            model.setConstWhereClause(copy(constWhere, copies, pool));
            model.setPostJoinWhereClause(copy(postJoinWhere, copies, pool));
            model.setOuterJoinExpressionClause(copy(outerJoin, copies, pool));
            model.setSkipped(isSkipped);
            model.getLatestBy().clear();
            for (int i = 0; i < latestBy.size(); i++) {
                model.addLatestBy(copy(latestBy.getQuick(i), copies, pool));
            }
        }
    }
}
