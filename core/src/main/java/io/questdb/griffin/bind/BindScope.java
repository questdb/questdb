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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WithClauseModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.Trimmable;
import org.jetbrains.annotations.Nullable;

/**
 * The binding state of one nesting depth: what the query binding at that depth holds while a sub-query of it binds
 * one depth deeper, namely the scope facts of its query blocks and the block lists its area binders fill and read
 * across expression binding. {@link BindScopeStack} keeps one per depth; the binder services read the current one.
 * <p>
 * Clause-specific state lives in lazy {@link Mutable} sub-scopes attached on first use and reused across future
 * compilations via {@link #clear()}, keeping fresh scopes small and skipping untouched clauses on clear.
 */
final class BindScope implements Mutable {
    final LowerCaseCharSequenceIntHashMap aliasSequences = new LowerCaseCharSequenceIntHashMap();
    final LowerCaseCharSequenceHashSet aliases = new LowerCaseCharSequenceHashSet();
    final IntHashSet intrinsicTimestampColumnIds = new IntHashSet();
    final IntHashSet joinNativeTimestampIds = new IntHashSet();
    final IntList projectionAliasIndexes = new IntList();
    final IntList sourceProjectionIndexes = new IntList();
    LowerCaseCharSequenceObjHashMap<CharSequence> currentHints;
    CharSequence currentQbName;
    LowerCaseCharSequenceObjHashMap<WithClauseModel> currentWithClauses;
    boolean hasWithin;
    QueryModel hintAliasRoot;
    boolean isInsideJoin;
    QueryModel namedWindowScope;
    // A horizon projection prefers exact source spelling, otherwise its first resolved timestamp.
    int preferredTimestampColumnId = -1;
    private final Meter meter = new Meter();
    private AggregateScope aggregate;
    private CursorScope cursor;
    private JoinScope join;
    private IntHashSet nonTimestampReferenceIds;
    private IntList orderOutputIndexes;
    private OuterScope outer;
    private PivotScope pivot;
    private OutputSchema referenceScope;
    private SampleByScope sampleBy;
    private LowerCaseCharSequenceIntHashMap selectAliasIndexes;
    private SubstitutionScope substitution;
    private TranslatingAliases translatingAliases;
    private IntHashSet translatingCopyIds;
    private WindowScope window;

    @Override
    public void clear() {
        aliasSequences.clear();
        aliases.clear();
        intrinsicTimestampColumnIds.clear();
        joinNativeTimestampIds.clear();
        projectionAliasIndexes.clear();
        sourceProjectionIndexes.clear();
        if (aggregate != null) {
            aggregate.clear();
        }
        if (cursor != null) {
            cursor.clear();
        }
        if (join != null) {
            join.clear();
        }
        if (nonTimestampReferenceIds != null) {
            nonTimestampReferenceIds.clear();
        }
        if (orderOutputIndexes != null) {
            orderOutputIndexes.clear();
        }
        if (outer != null) {
            outer.clear();
        }
        if (pivot != null) {
            pivot.clear();
        }
        if (referenceScope != null) {
            referenceScope.clearAndTrim();
        }
        if (sampleBy != null) {
            sampleBy.clear();
        }
        if (selectAliasIndexes != null) {
            selectAliasIndexes.clear();
        }
        if (substitution != null) {
            substitution.clear();
        }
        if (translatingAliases != null) {
            translatingAliases.clear();
        }
        if (translatingCopyIds != null) {
            translatingCopyIds.clear();
        }
        if (window != null) {
            window.clear();
        }
        currentHints = null;
        currentQbName = null;
        currentWithClauses = null;
        hasWithin = false;
        hintAliasRoot = null;
        isInsideJoin = false;
        namedWindowScope = null;
        preferredTimestampColumnId = -1;
    }

    void addNonTimestampReferenceId(int columnId) {
        if (nonTimestampReferenceIds == null) {
            nonTimestampReferenceIds = new IntHashSet();
        }
        nonTimestampReferenceIds.add(columnId);
    }

    void addTranslatingCopyId(int columnId) {
        if (translatingCopyIds == null) {
            translatingCopyIds = new IntHashSet();
        }
        translatingCopyIds.add(columnId);
    }

    AggregateScope aggregate() {
        if (aggregate == null) {
            aggregate = new AggregateScope();
        }
        return aggregate;
    }

    /**
     * The largest room, in values, that a list, set or map of the scope or of one of its nested scopes has, which
     * {@link BindScopeStack#clear()} trims the scope by. The schemas trim themselves, see
     * {@link OutputSchema#clearAndTrim()}.
     */
    int capacity() {
        return meter.capacity(this);
    }

    void clearCursor() {
        if (cursor != null) {
            cursor.clear();
        }
    }

    void clearReferenceScope() {
        if (referenceScope != null) {
            referenceScope.clear();
        }
    }

    void clearSelectAliasIndexes() {
        if (selectAliasIndexes != null) {
            selectAliasIndexes.clear();
        }
    }

    void clearTimestampSubqueries() {
        if (sampleBy != null) {
            sampleBy.timestampFromSubquery = null;
            sampleBy.timestampToSubquery = null;
        }
    }

    CursorScope cursor() {
        if (cursor == null) {
            cursor = new CursorScope();
        }
        return cursor;
    }

    CursorScope cursorOrNull() {
        return cursor;
    }

    boolean hasCursorNodes() {
        return cursor != null && cursor.nodes.size() > 0;
    }

    /**
     * Whether the depth has any enclosing LATERAL or correlation scopes.
     */
    boolean hasEnclosingScopes() {
        return outer != null && outer.hasVisibleScope();
    }

    /**
     * Whether the depth binds a LATERAL body, whose names may read the columns of an enclosing scope. A scope that a
     * sub-query of WHERE may only correlate with does not count: it binds as a sub-query reading no outer column does
     * until a name reads one, see {@link OuterScope#correlationScopeCount}.
     */
    boolean hasOuterScopes() {
        return outer != null && outer.hasVisibleOuterScope();
    }

    /**
     * Whether the innermost visible enclosing scope is a genuine LATERAL join body (not a WHERE/SELECT/EXISTS/IN
     * subquery correlation scope).
     */
    boolean isLateralBody() {
        return outer != null && outer.isLateralBody();
    }

    boolean hasReferenceScopeColumns() {
        return referenceScope != null && referenceScope.getColumnCount() > 0;
    }

    boolean isNonTimestampReference(int columnId) {
        return nonTimestampReferenceIds != null && nonTimestampReferenceIds.contains(columnId);
    }

    boolean isTranslatingCopy(int columnId) {
        return translatingCopyIds != null && translatingCopyIds.contains(columnId);
    }

    JoinScope join() {
        if (join == null) {
            join = new JoinScope();
        }
        return join;
    }

    IntList orderOutputIndexes() {
        if (orderOutputIndexes == null) {
            orderOutputIndexes = new IntList();
        }
        return orderOutputIndexes;
    }

    OuterScope outer() {
        if (outer == null) {
            outer = new OuterScope();
        }
        return outer;
    }

    int outerColumnCount() {
        return outer != null ? outer.columnIds.size() : 0;
    }

    OuterScope outerOrNull() {
        return outer;
    }

    PivotScope pivot() {
        if (pivot == null) {
            pivot = new PivotScope();
        }
        return pivot;
    }

    OutputSchema referenceScope() {
        if (referenceScope == null) {
            referenceScope = new OutputSchema();
        }
        return referenceScope;
    }

    /**
     * Starts a projection's alias space afresh.
     */
    void resetAliases() {
        aliases.clear();
        aliasSequences.clear();
    }

    /**
     * Starts a projection's alias space afresh, with the names of {@code seed} taken.
     */
    void resetAliases(OutputSchema seed) {
        resetAliases();
        for (int i = 0, n = seed.getColumnCount(); i < n; i++) {
            aliases.add(seed.getColumnName(i));
        }
    }

    SampleByScope sampleBy() {
        if (sampleBy == null) {
            sampleBy = new SampleByScope();
        }
        return sampleBy;
    }

    SampleByScope sampleByOrNull() {
        return sampleBy;
    }

    LowerCaseCharSequenceIntHashMap selectAliasIndexes() {
        if (selectAliasIndexes == null) {
            selectAliasIndexes = new LowerCaseCharSequenceIntHashMap();
        }
        return selectAliasIndexes;
    }

    SubstitutionScope substitution() {
        if (substitution == null) {
            substitution = new SubstitutionScope();
        }
        return substitution;
    }

    /**
     * The most values that a list, set or map of the scope or of one of its nested scopes held at once since the
     * previous call, see {@link Trimmable#takePeakSize()}, which {@link BindScopeStack#clear()} trims
     * the scope by.
     */
    int takePeakSize() {
        return meter.takePeakSize(this);
    }

    TranslatingAliases translatingAliases() {
        if (translatingAliases == null) {
            translatingAliases = new TranslatingAliases();
        }
        return translatingAliases;
    }

    WindowScope window() {
        if (window == null) {
            window = new WindowScope();
        }
        return window;
    }

    private void measure(Meter meter) {
        meter.of(aliasSequences);
        meter.of(aliases);
        meter.of(intrinsicTimestampColumnIds);
        meter.of(joinNativeTimestampIds);
        meter.of(projectionAliasIndexes);
        meter.of(sourceProjectionIndexes);
        if (aggregate != null) {
            aggregate.measure(meter);
        }
        if (cursor != null) {
            cursor.measure(meter);
        }
        if (join != null) {
            join.measure(meter);
        }
        if (nonTimestampReferenceIds != null) {
            meter.of(nonTimestampReferenceIds);
        }
        if (orderOutputIndexes != null) {
            meter.of(orderOutputIndexes);
        }
        if (outer != null) {
            outer.measure(meter);
        }
        if (pivot != null) {
            pivot.measure(meter);
        }
        if (sampleBy != null) {
            sampleBy.measure(meter);
        }
        if (selectAliasIndexes != null) {
            meter.of(selectAliasIndexes);
        }
        if (substitution != null) {
            substitution.measure(meter);
        }
        if (translatingAliases != null) {
            translatingAliases.measure(meter);
        }
        if (translatingCopyIds != null) {
            meter.of(translatingCopyIds);
        }
        if (window != null) {
            window.measure(meter);
        }
    }

    static final class AggregateScope implements Mutable {
        final IntIntHashMap columnMappings = new IntIntHashMap();
        // the plan key of each GROUP BY list position of a ROLLUP, CUBE or GROUPING SETS block, -1 for the SAMPLE BY bucket
        final IntList groupingKeyIndexes = new IntList();
        final ObjList<ExpressionNode> groupingNodes = new ObjList<>();
        final ObjList<ExpressionNode> postGroupScalarExpressions = new ObjList<>();
        // the select column each name of havingAliases reads
        final ObjIntHashMap<ExpressionNode> havingAliasColumns = new ObjIntHashMap<>();
        // the names of the HAVING clause that read a select alias, in the order the clause resolves them
        final ObjList<ExpressionNode> havingAliases = new ObjList<>();
        // the column of the HAVING clause's projection that computes each select column, -1 for the others
        final IntList havingColumnIds = new IntList();
        final ObjList<ExpressionNode> nodes = new ObjList<>();
        // for window-over-aggregate ORDER BY items rewritten directly to an aggregate/key output, its column id; -1 otherwise
        final IntList orderColumnIds = new IntList();
        final ObjList<ExpressionNode> orderExpressions = new ObjList<>();
        final ObjObjHashMap<ExpressionNode, BoundExpression> projectionExpressions = new ObjObjHashMap<>();
        final IntList projectionIndexes = new IntList();
        final ObjList<ExpressionNode> selectExpressions = new ObjList<>();
        final ObjList<BoundExpression> substitutions = new ObjList<>();
        private final IntList hashes = new IntList();
        boolean isImplicitAggregation;
        // true while the names of the HAVING clause resolve, which read an outer column ahead of a select alias
        boolean isResolvingHaving;
        QueryModel model;

        @Override
        public void clear() {
            clearNodes();
            columnMappings.clear();
            groupingKeyIndexes.clear();
            groupingNodes.clear();
            postGroupScalarExpressions.clear();
            clearHaving();
            orderColumnIds.clear();
            orderExpressions.clear();
            projectionExpressions.clear();
            projectionIndexes.clear();
            selectExpressions.clear();
            substitutions.clear();
            isImplicitAggregation = false;
            isResolvingHaving = false;
            model = null;
        }

        /**
         * Adds an aggregate of the block being bound, see {@link #findNode}.
         */
        void addNode(ExpressionNode node) {
            nodes.add(node);
            hashes.add(ExpressionNode.hashNodesExact(node));
        }

        void clearHaving() {
            havingAliasColumns.clear();
            havingAliases.clear();
            havingColumnIds.clear();
        }

        void clearNodes() {
            nodes.clear();
            hashes.clear();
        }

        /**
         * The index of the aggregate of the block that is {@code node} or computes the same value as an equal
         * expression tree; -1 when there is none.
         */
        int findNode(ExpressionNode node) {
            final int identity = nodes.indexOf(node);
            if (identity >= 0) {
                return identity;
            }
            final int hash = ExpressionNode.hashNodesExact(node);
            for (int i = 0, n = nodes.size(); i < n; i++) {
                if (hashes.getQuick(i) == hash && ExpressionNode.compareNodesExact(node, nodes.getQuick(i))) {
                    return i;
                }
            }
            return -1;
        }

        void measure(Meter meter) {
            meter.of(columnMappings);
            meter.of(groupingKeyIndexes);
            meter.of(groupingNodes);
            meter.of(postGroupScalarExpressions);
            meter.of(havingAliasColumns);
            meter.of(havingAliases);
            meter.of(havingColumnIds);
            meter.of(nodes);
            meter.of(orderColumnIds);
            meter.of(orderExpressions);
            meter.of(projectionExpressions);
            meter.of(projectionIndexes);
            meter.of(selectExpressions);
            meter.of(substitutions);
            meter.of(hashes);
        }

        void removeNode(int index) {
            nodes.remove(index);
            hashes.removeIndex(index);
        }
    }

    static final class CursorScope implements Mutable {
        /**
         * The columns of the input of a SELECT whose list holds cursor calls, over which those calls resolve names.
         */
        final OutputSchema callInput = new OutputSchema();
        final ObjList<ColumnExpression> columns = new ObjList<>();
        final ObjList<CharSequence> names = new ObjList<>();
        final ObjList<ExpressionNode> nodes = new ObjList<>();
        final IntList projectionSources = new IntList();
        final IntList sourceIndexes = new IntList();
        final ObjList<ExpressionNode> sources = new ObjList<>();

        @Override
        public void clear() {
            callInput.clearAndTrim();
            columns.clear();
            names.clear();
            nodes.clear();
            projectionSources.clear();
            sourceIndexes.clear();
            sources.clear();
        }

        void measure(Meter meter) {
            meter.of(columns);
            meter.of(names);
            meter.of(nodes);
            meter.of(projectionSources);
            meter.of(sourceIndexes);
            meter.of(sources);
        }
    }

    static final class JoinScope implements Mutable {
        /**
         * Per join input, the number of columns of the join's output up to the last one of the input.
         */
        final IntList columnEnds = new IntList();
        /**
         * Per join input, the number of columns of the join's output before the comma group of the input.
         */
        final IntList columnStarts = new IntList();
        /**
         * The equalities between two columns of one join input that the join graph derived, pending binding as filters.
         */
        final ObjList<JoinEquality> derivedEqualities = new ObjList<>();
        final ObjList<QueryModel> hintAliasModels = new ObjList<>();
        final ObjList<CharSequence> hintAliases = new ObjList<>();
        /**
         * Per join input, the ON clause terms pending binding: the residual of an outer ON clause; the constant terms
         * of an inner one, which filter the input's own step when the join has an outer or temporal step, and the last
         * step otherwise.
         */
        final ObjList<ExpressionNode> onNodes = new ObjList<>();
        final ObjList<ExpressionNode> residualNodes = new ObjList<>();
        /**
         * Per residual conjunct, the input whose ON clause spells it, -1 for WHERE, which resolves the conjunct's names;
         * {@link #residualOrigins} holds -1 also for an ON conjunct that filters the joined rows.
         */
        final IntList residualClauses = new IntList();
        final IntList residualOrigins = new IntList();
        final IntList windowJoinAggregateSteps = new IntList();
        /**
         * The input whose ON clause resolves the names read now, -1 for WHERE.
         */
        int nameClause = -1;

        @Override
        public void clear() {
            columnEnds.clear();
            columnStarts.clear();
            derivedEqualities.clear();
            hintAliasModels.clear();
            hintAliases.clear();
            onNodes.clear();
            residualNodes.clear();
            residualClauses.clear();
            residualOrigins.clear();
            windowJoinAggregateSteps.clear();
            nameClause = -1;
        }

        void measure(Meter meter) {
            meter.of(columnEnds);
            meter.of(columnStarts);
            meter.of(derivedEqualities);
            meter.of(hintAliasModels);
            meter.of(hintAliases);
            meter.of(onNodes);
            meter.of(residualNodes);
            meter.of(residualClauses);
            meter.of(residualOrigins);
            meter.of(windowJoinAggregateSteps);
        }
    }

    static final class OuterScope implements Mutable {
        private static final int FLAG_LATERAL = 1;
        private static final int FLAG_HIDDEN = 2;

        final IntList columnIds = new IntList();
        final ObjList<LowerCaseCharSequenceObjHashMap<WithClauseModel>> enclosingWithClauses = new ObjList<>();
        final IntList hiddenStack = new IntList();
        final IntList scopeFlags = new IntList();
        final ObjList<OutputSchema> scopes = new ObjList<>();
        /**
         * How many of the first {@link #scopes} a sub-query of WHERE may correlate with, see
         * {@link BindScopeStack#addCorrelationScopes}: names resolve in them as in the scopes of a LATERAL body, but
         * they do not make the depth a LATERAL body, see {@link #hasOuterScopes}.
         */
        int correlationScopeCount;

        @Override
        public void clear() {
            columnIds.clear();
            enclosingWithClauses.clear();
            hiddenStack.clear();
            scopeFlags.clear();
            scopes.clear();
            correlationScopeCount = 0;
        }

        private static boolean isCteVisibleIn(
                @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses,
                @Nullable CharSequence cteName,
                int cteId
        ) {
            if (withClauses == null || withClauses.size() == 0) {
                return false;
            }
            if (cteName != null) {
                final WithClauseModel direct = withClauses.get(cteName);
                if (direct != null && direct.getCteId() == cteId) {
                    return true;
                }
            }
            final ObjList<CharSequence> keys = withClauses.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                final WithClauseModel wcm = withClauses.get(keys.getQuick(i));
                if (wcm != null && wcm.getCteId() == cteId) {
                    return true;
                }
            }
            return false;
        }

        boolean hasVisibleOuterScope() {
            for (int i = correlationScopeCount, n = scopes.size(); i < n; i++) {
                if ((scopeFlags.getQuick(i) & FLAG_HIDDEN) == 0) {
                    return true;
                }
            }
            return false;
        }

        boolean hasVisibleScope() {
            for (int i = 0, n = scopes.size(); i < n; i++) {
                if ((scopeFlags.getQuick(i) & FLAG_HIDDEN) == 0) {
                    return true;
                }
            }
            return false;
        }

        int hideAll() {
            final int mark = hiddenStack.size();
            for (int i = 0, n = scopes.size(); i < n; i++) {
                final int flags = scopeFlags.getQuick(i);
                if ((flags & FLAG_HIDDEN) == 0) {
                    scopeFlags.setQuick(i, flags | FLAG_HIDDEN);
                    hiddenStack.add(i);
                }
            }
            return mark;
        }

        int hideCorrelationScopesForCte(@Nullable CharSequence cteName, int cteId) {
            final int mark = hiddenStack.size();
            boolean isHidingRest = false;
            for (int i = 0, n = scopes.size(); i < n; i++) {
                final int flags = scopeFlags.getQuick(i);
                if (!isHidingRest && isCteVisibleIn(enclosingWithClauses.getQuick(i), cteName, cteId)) {
                    isHidingRest = true;
                }
                if (isHidingRest && (flags & FLAG_HIDDEN) == 0) {
                    scopeFlags.setQuick(i, flags | FLAG_HIDDEN);
                    hiddenStack.add(i);
                }
            }
            return mark;
        }

        boolean isHidden(int index) {
            return (scopeFlags.getQuick(index) & FLAG_HIDDEN) != 0;
        }

        boolean isLateral(int index) {
            return (scopeFlags.getQuick(index) & FLAG_LATERAL) != 0;
        }

        boolean isLateralBody() {
            for (int i = scopes.size() - 1; i >= 0; i--) {
                final int flags = scopeFlags.getQuick(i);
                if ((flags & FLAG_HIDDEN) == 0) {
                    return (flags & FLAG_LATERAL) != 0;
                }
            }
            return false;
        }

        void measure(Meter meter) {
            meter.of(columnIds);
            meter.of(enclosingWithClauses);
            meter.of(hiddenStack);
            meter.of(scopeFlags);
            meter.of(scopes);
        }

        void pop() {
            final int last = scopes.size() - 1;
            scopes.remove(last);
            scopeFlags.setPos(last);
            enclosingWithClauses.remove(last);
        }

        void push(OutputSchema scope, boolean isLateral, @Nullable LowerCaseCharSequenceObjHashMap<WithClauseModel> withClauses) {
            scopes.add(scope);
            scopeFlags.add(isLateral ? FLAG_LATERAL : 0);
            enclosingWithClauses.add(withClauses);
        }

        void restoreHidden(int mark) {
            for (int i = hiddenStack.size() - 1; i >= mark; i--) {
                final int idx = hiddenStack.getQuick(i);
                scopeFlags.setQuick(idx, scopeFlags.getQuick(idx) & ~FLAG_HIDDEN);
            }
            hiddenStack.setPos(mark);
        }
    }

    static final class PivotScope implements Mutable {
        final ObjList<CharSequence> forAliases = new ObjList<>();
        final IntList indexes = new IntList();
        final ObjList<CharSequence> keyAliases = new ObjList<>();
        final IntList keyIndexes = new IntList();
        final ObjList<PivotBinder.WindowJoinPivotAggregate> windowJoinAggregates = new ObjList<>();

        @Override
        public void clear() {
            forAliases.clear();
            indexes.clear();
            keyAliases.clear();
            keyIndexes.clear();
            windowJoinAggregates.clear();
        }

        void measure(Meter meter) {
            meter.of(forAliases);
            meter.of(indexes);
            meter.of(keyAliases);
            meter.of(keyIndexes);
            meter.of(windowJoinAggregates);
        }
    }

    static final class SampleByScope implements Mutable {
        final ObjList<BoundExpression> fillBindings = new ObjList<>();
        // the FROM and TO bounds the SAMPLE BY of this level binds, which its fill reads
        BoundExpression from;
        int timestampColumnId = -1;
        QueryModel timestampFromSubquery;
        int timestampSubqueryType;
        QueryModel timestampToSubquery;
        BoundExpression to;

        @Override
        public void clear() {
            fillBindings.clear();
            from = null;
            timestampColumnId = -1;
            timestampFromSubquery = null;
            timestampSubqueryType = 0;
            timestampToSubquery = null;
            to = null;
        }

        void measure(Meter meter) {
            meter.of(fillBindings);
        }
    }

    static final class SubstitutionScope implements Mutable {
        final ObjList<ColumnExpression> columns = new ObjList<>();
        final ObjList<ExpressionNode> nodes = new ObjList<>();

        @Override
        public void clear() {
            columns.clear();
            nodes.clear();
        }

        void measure(Meter meter) {
            meter.of(columns);
            meter.of(nodes);
        }
    }

    /**
     * Projection aliases: the first reference to a column fixes its alias.
     */
    static final class TranslatingAliases implements Mutable {
        private final IntHashSet columnIds = new IntHashSet();
        private final IntList inputColumnIds = new IntList();
        private final LowerCaseCharSequenceHashSet names = new LowerCaseCharSequenceHashSet();
        private final LowerCaseCharSequenceIntHashMap sequences = new LowerCaseCharSequenceIntHashMap();

        @Override
        public void clear() {
            columnIds.clear();
            inputColumnIds.clear();
            names.clear();
            sequences.clear();
        }

        CharSequence add(int columnId, CharSequence name, CharacterStore store) {
            if (!columnIds.add(columnId)) {
                return name;
            }
            final CharSequence alias = SqlUtil.createColumnAlias(store, name, -1, names, sequences, false);
            names.add(alias);
            return alias;
        }

        /**
         * Keeps the alias a query gives a column, which a later column that names itself takes no more.
         */
        CharSequence addExplicit(CharSequence alias) {
            names.add(alias);
            return alias;
        }

        void addArguments(BoundExpression expression, OutputSchema input, CharacterStore store) {
            inputColumnIds.clear();
            LogicalPlans.collectInputColumnIds(expression, input, inputColumnIds);
            for (int i = 0, n = inputColumnIds.size(); i < n; i++) {
                final int columnId = inputColumnIds.getQuick(i);
                add(columnId, input.getColumnName(input.getColumnIndexById(columnId)), store);
            }
        }

        void measure(Meter meter) {
            meter.of(columnIds);
            meter.of(inputColumnIds);
            meter.of(names);
            meter.of(sequences);
        }
    }

    static final class WindowScope implements Mutable {
        final ObjList<ExpressionNode> aliasCopies = new ObjList<>();
        final IntList aliasCopyColumns = new IntList();
        final IntList aliasIds = new IntList();
        final IntList aliasReferenceColumns = new IntList();
        final ObjList<ExpressionNode> aliasReferences = new ObjList<>();
        final ObjList<ExpressionNode> aliasResolutions = new ObjList<>();
        final OutputSchema bindingSchema = new OutputSchema();
        final IntList columnIds = new IntList();
        final OutputSchema inputScope = new OutputSchema();
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ObjList<WindowSpec> levelSpecs = new ObjList<>();
        final IntList levels = new IntList();
        final ObjList<CharSequence> names = new ObjList<>();
        /**
         * The index in {@link #nodes} of the window node each window call occurrence binds as.
         */
        final ObjIntHashMap<ExpressionNode> nodeIndexes = new ObjIntHashMap<>();
        final ObjList<ExpressionNode> nodes = new ObjList<>();
        /**
         * The window call, as written in the query, that each bound copy of a window call stands for.
         */
        final ObjObjHashMap<ExpressionNode, ExpressionNode> occurrences = new ObjObjHashMap<>();
        final ObjList<ExpressionNode> orderExpressions = new ObjList<>();
        final ObjList<ExpressionNode> selectExpressions = new ObjList<>();
        final ObjIntHashMap<ExpressionNode> selectIndexes = new ObjIntHashMap<>();
        LogicalPlan input;
        LogicalPlan inputScopePlan;

        @Override
        public void clear() {
            aliasCopies.clear();
            aliasCopyColumns.clear();
            aliasIds.clear();
            aliasReferenceColumns.clear();
            aliasReferences.clear();
            aliasResolutions.clear();
            bindingSchema.clearAndTrim();
            columnIds.clear();
            inputScope.clearAndTrim();
            keyTypes.clear();
            levelSpecs.clear();
            levels.clear();
            names.clear();
            nodeIndexes.clear();
            nodes.clear();
            occurrences.clear();
            orderExpressions.clear();
            selectExpressions.clear();
            selectIndexes.clear();
            input = null;
            inputScopePlan = null;
        }

        void measure(Meter meter) {
            meter.of(aliasCopies);
            meter.of(aliasCopyColumns);
            meter.of(aliasIds);
            meter.of(aliasReferenceColumns);
            meter.of(aliasReferences);
            meter.of(aliasResolutions);
            meter.of(columnIds);
            meter.of(levelSpecs);
            meter.of(levels);
            meter.of(names);
            meter.of(nodeIndexes);
            meter.of(nodes);
            meter.of(occurrences);
            meter.of(orderExpressions);
            meter.of(selectExpressions);
            meter.of(selectIndexes);
        }
    }

    /**
     * Reads every list, set and map of a scope and of its nested scopes the same way, either the room each has or the
     * most values each held since the previous reading, so that {@link #capacity()} and {@link #takePeakSize()} read
     * the same collections.
     */
    private static final class Meter {
        private boolean isPeak;
        private int value;

        int capacity(BindScope scope) {
            return read(scope, false);
        }

        void of(LowerCaseCharSequenceIntHashMap map) {
            value = Math.max(value, isPeak ? map.takePeakSize() : map.capacity());
        }

        void of(ObjIntHashMap<?> map) {
            value = Math.max(value, isPeak ? map.takePeakSize() : map.capacity());
        }

        void of(Trimmable collection) {
            value = Math.max(value, isPeak ? collection.takePeakSize() : collection.capacity());
        }

        int takePeakSize(BindScope scope) {
            return read(scope, true);
        }

        private int read(BindScope scope, boolean isPeak) {
            this.isPeak = isPeak;
            value = 0;
            scope.measure(this);
            return value;
        }
    }
}
