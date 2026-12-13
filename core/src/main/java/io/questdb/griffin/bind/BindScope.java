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
    boolean hasWithin;
    QueryModel hintAliasRoot;
    boolean isInsideJoin;
    QueryModel namedWindowScope;
    // A horizon projection prefers exact source spelling, otherwise its first resolved timestamp.
    int preferredTimestampColumnId = -1;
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

    AggregateScope aggregateOrNull() {
        return aggregate;
    }

    /**
     * The largest room, in values, that a list, set or map of the scope or of one of its nested scopes has, which
     * {@link BindScopeStack#clear()} trims the scope by. The schemas trim themselves, see
     * {@link OutputSchema#clearAndTrim()}.
     */
    int capacity() {
        int capacity = Math.max(aliasSequences.capacity(), aliases.capacity());
        capacity = Math.max(capacity, intrinsicTimestampColumnIds.capacity());
        capacity = Math.max(capacity, joinNativeTimestampIds.capacity());
        capacity = Math.max(capacity, projectionAliasIndexes.capacity());
        capacity = Math.max(capacity, sourceProjectionIndexes.capacity());
        if (aggregate != null) {
            capacity = Math.max(capacity, aggregate.capacity());
        }
        if (cursor != null) {
            capacity = Math.max(capacity, cursor.capacity());
        }
        if (join != null) {
            capacity = Math.max(capacity, join.capacity());
        }
        if (nonTimestampReferenceIds != null) {
            capacity = Math.max(capacity, nonTimestampReferenceIds.capacity());
        }
        if (orderOutputIndexes != null) {
            capacity = Math.max(capacity, orderOutputIndexes.capacity());
        }
        if (outer != null) {
            capacity = Math.max(capacity, outer.capacity());
        }
        if (pivot != null) {
            capacity = Math.max(capacity, pivot.capacity());
        }
        if (sampleBy != null) {
            capacity = Math.max(capacity, sampleBy.capacity());
        }
        if (selectAliasIndexes != null) {
            capacity = Math.max(capacity, selectAliasIndexes.capacity());
        }
        if (substitution != null) {
            capacity = Math.max(capacity, substitution.capacity());
        }
        if (translatingAliases != null) {
            capacity = Math.max(capacity, translatingAliases.capacity());
        }
        if (translatingCopyIds != null) {
            capacity = Math.max(capacity, translatingCopyIds.capacity());
        }
        if (window != null) {
            capacity = Math.max(capacity, window.capacity());
        }
        return capacity;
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

    boolean hasAggregateScope() {
        return aggregate != null;
    }

    boolean hasCursorNodes() {
        return cursor != null && cursor.nodes.size() > 0;
    }

    boolean hasCursorScope() {
        return cursor != null;
    }

    boolean hasJoinScope() {
        return join != null;
    }

    boolean hasNonTimestampReferenceIds() {
        return nonTimestampReferenceIds != null;
    }

    boolean hasOrderOutputIndexes() {
        return orderOutputIndexes != null;
    }

    boolean hasOuterScope() {
        return outer != null;
    }

    boolean hasOuterScopes() {
        return outer != null && outer.scopes.size() > 0;
    }

    boolean hasPivotScope() {
        return pivot != null;
    }

    boolean hasReferenceScope() {
        return referenceScope != null;
    }

    boolean hasReferenceScopeColumns() {
        return referenceScope != null && referenceScope.getColumnCount() > 0;
    }

    boolean hasSampleByScope() {
        return sampleBy != null;
    }

    boolean hasSelectAliasIndexes() {
        return selectAliasIndexes != null;
    }

    boolean hasSubstitutionScope() {
        return substitution != null;
    }

    boolean hasTranslatingAliases() {
        return translatingAliases != null;
    }

    boolean hasTranslatingCopyIds() {
        return translatingCopyIds != null;
    }

    boolean hasWindowScope() {
        return window != null;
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

    JoinScope joinOrNull() {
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

    PivotScope pivotOrNull() {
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

    SubstitutionScope substitutionOrNull() {
        return substitution;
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

    WindowScope windowOrNull() {
        return window;
    }

    static final class AggregateScope implements Mutable {
        final IntIntHashMap columnMappings = new IntIntHashMap();
        // the plan key of each GROUP BY list position of a ROLLUP, CUBE or GROUPING SETS block, -1 for the SAMPLE BY bucket
        final IntList groupingKeyIndexes = new IntList();
        final ObjList<ExpressionNode> groupingNodes = new ObjList<>();
        final ObjList<ExpressionNode> nodes = new ObjList<>();
        final ObjList<ExpressionNode> orderExpressions = new ObjList<>();
        final ObjObjHashMap<ExpressionNode, BoundExpression> projectionExpressions = new ObjObjHashMap<>();
        final IntList projectionIndexes = new IntList();
        final ObjList<ExpressionNode> selectExpressions = new ObjList<>();
        final ObjList<BoundExpression> substitutions = new ObjList<>();
        private final IntList hashes = new IntList();
        boolean isImplicitAggregation;

        @Override
        public void clear() {
            clearNodes();
            columnMappings.clear();
            groupingKeyIndexes.clear();
            groupingNodes.clear();
            orderExpressions.clear();
            projectionExpressions.clear();
            projectionIndexes.clear();
            selectExpressions.clear();
            substitutions.clear();
            isImplicitAggregation = false;
        }

        int capacity() {
            int capacity = Math.max(columnMappings.capacity(), groupingKeyIndexes.capacity());
            capacity = Math.max(capacity, groupingNodes.capacity());
            capacity = Math.max(capacity, nodes.capacity());
            capacity = Math.max(capacity, orderExpressions.capacity());
            capacity = Math.max(capacity, projectionExpressions.capacity());
            capacity = Math.max(capacity, projectionIndexes.capacity());
            capacity = Math.max(capacity, selectExpressions.capacity());
            capacity = Math.max(capacity, substitutions.capacity());
            capacity = Math.max(capacity, hashes.capacity());
            return capacity;
        }

        /**
         * Adds an aggregate of the block being bound, see {@link #findNode}.
         */
        void addNode(ExpressionNode node) {
            nodes.add(node);
            hashes.add(ExpressionNode.hashNodesExact(node));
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

        int capacity() {
            int capacity = columns.capacity();
            capacity = Math.max(capacity, names.capacity());
            capacity = Math.max(capacity, nodes.capacity());
            capacity = Math.max(capacity, projectionSources.capacity());
            capacity = Math.max(capacity, sourceIndexes.capacity());
            capacity = Math.max(capacity, sources.capacity());
            return capacity;
        }
    }

    static final class JoinScope implements Mutable {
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
        final IntList residualOrigins = new IntList();
        final IntList windowJoinAggregateSteps = new IntList();

        @Override
        public void clear() {
            derivedEqualities.clear();
            hintAliasModels.clear();
            hintAliases.clear();
            onNodes.clear();
            residualNodes.clear();
            residualOrigins.clear();
            windowJoinAggregateSteps.clear();
        }

        int capacity() {
            int capacity = derivedEqualities.capacity();
            capacity = Math.max(capacity, hintAliasModels.capacity());
            capacity = Math.max(capacity, hintAliases.capacity());
            capacity = Math.max(capacity, onNodes.capacity());
            capacity = Math.max(capacity, residualNodes.capacity());
            capacity = Math.max(capacity, residualOrigins.capacity());
            capacity = Math.max(capacity, windowJoinAggregateSteps.capacity());
            return capacity;
        }
    }

    static final class OuterScope implements Mutable {
        final IntList columnIds = new IntList();
        final ObjList<OutputSchema> scopes = new ObjList<>();

        @Override
        public void clear() {
            columnIds.clear();
            scopes.clear();
        }

        int capacity() {
            int capacity = columnIds.capacity();
            capacity = Math.max(capacity, scopes.capacity());
            return capacity;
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

        int capacity() {
            int capacity = forAliases.capacity();
            capacity = Math.max(capacity, indexes.capacity());
            capacity = Math.max(capacity, keyAliases.capacity());
            capacity = Math.max(capacity, keyIndexes.capacity());
            capacity = Math.max(capacity, windowJoinAggregates.capacity());
            return capacity;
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

        int capacity() {
            return fillBindings.capacity();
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

        int capacity() {
            int capacity = columns.capacity();
            capacity = Math.max(capacity, nodes.capacity());
            return capacity;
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

        int capacity() {
            int capacity = Math.max(columnIds.capacity(), inputColumnIds.capacity());
            capacity = Math.max(capacity, names.capacity());
            return Math.max(capacity, sequences.capacity());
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

        int capacity() {
            int capacity = aliasCopies.capacity();
            capacity = Math.max(capacity, aliasCopyColumns.capacity());
            capacity = Math.max(capacity, aliasIds.capacity());
            capacity = Math.max(capacity, aliasReferenceColumns.capacity());
            capacity = Math.max(capacity, aliasReferences.capacity());
            capacity = Math.max(capacity, aliasResolutions.capacity());
            capacity = Math.max(capacity, columnIds.capacity());
            capacity = Math.max(capacity, levelSpecs.capacity());
            capacity = Math.max(capacity, levels.capacity());
            capacity = Math.max(capacity, names.capacity());
            capacity = Math.max(capacity, nodeIndexes.capacity());
            capacity = Math.max(capacity, nodes.capacity());
            capacity = Math.max(capacity, occurrences.capacity());
            capacity = Math.max(capacity, orderExpressions.capacity());
            capacity = Math.max(capacity, selectExpressions.capacity());
            capacity = Math.max(capacity, selectIndexes.capacity());
            return capacity;
        }
    }
}
