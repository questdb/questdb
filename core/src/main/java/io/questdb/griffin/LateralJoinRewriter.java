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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelWrapper;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.TestOnly;

import java.util.ArrayDeque;

import static io.questdb.griffin.SqlCodeGenerator.joinsRequiringTimestamp;
import static io.questdb.griffin.SqlOptimiser.*;
import static io.questdb.griffin.model.IQueryModel.*;

/**
 * Decorrelates lateral joins into standard hash joins,
 * based on the Neumann-Kemper "Unnesting Arbitrary Queries" technique.
 *
 * @see <a href="https://btw-2015.informatik.uni-hamburg.de/res/proceedings/Hauptband/Wiss/Neumann-Unnesting_Arbitrary_Querie.pdf">
 * Neumann, Kemper — Unnesting Arbitrary Queries (BTW 2015)</a>
 */
class LateralJoinRewriter implements Mutable {
    // Stands in for the compensated count inside a lifted filter guard.
    // materializeLateralCountCarrier substitutes the compensated template for it, which
    // is the value the filter has to judge - the raw column is NULL for an outer row
    // with no group, and NULL fails every comparison.
    static final String LATERAL_COUNT_PLACEHOLDER = "__qdb_lateral_count__";
    // Alias prefix of the joins that this rewriter inserts for outer references. SqlOptimiser
    // recognises those joins by it.
    static final String OUTER_REF_PREFIX = "__qdb_outer_ref__";
    // Alias prefix of coalesced outer-ref tag columns emitted directly on a JOIN_FULL_OUTER model.
    static final String FULL_JOIN_TAG_PREFIX = "__qdb_full_tag__";
    // Alias prefix of the sub-query of wrapWithOuterRefCopy() that takes the place of a relation
    // without a name
    private static final String RELATION_ALIAS_PREFIX = "__qdb_relation__";
    private static final int CMP_EQ = 0;
    private static final int CMP_GE = 5;
    private static final int CMP_GT = 4;
    private static final int CMP_LE = 3;
    private static final int CMP_LT = 2;
    private static final int CMP_NE = 1;
    private static final int CMP_NONE = -1;
    private static final int CORRELATED_WHERE = 1;
    private static final int CORRELATED_PROJECTION = CORRELATED_WHERE << 1;
    private static final int CORRELATED_ORDER_BY = CORRELATED_PROJECTION << 1;
    private static final int CORRELATED_GROUP_BY = CORRELATED_ORDER_BY << 1;
    private static final int CORRELATED_SAMPLE_BY = CORRELATED_GROUP_BY << 1;
    private static final int CORRELATED_LATEST_BY = CORRELATED_SAMPLE_BY << 1;
    private static final int CORRELATED_LIMIT = CORRELATED_LATEST_BY << 1;
    private static final int CORRELATED_JOIN_ON = CORRELATED_LIMIT << 1;
    private static final String COUNT_CARRIER_PREFIX = "__qdb_count_carrier__";
    private static final String COUNT_DRIVER_PREFIX = "__qdb_count_driver__";
    // Column count threshold above which clearEquatedColumns() shrinks the union-find scratch buffers
    private static final int EQUATED_COLUMNS_INITIAL_CAPACITY = 16;
    // Name prefix of the placeholder that stands for a column that Pass 3 lifts out of a LATERAL
    // body until rewriteSelectClause() names the column, see liftBindingToken()
    private static final String LIFT_BINDING_PREFIX = "__qdb_lateral_bind__";
    // sentinel for a LIMIT term that is not a compile-time constant; a bare
    // CONSTANT token is unsigned so a real limit can never collide with it
    private static final long LIMIT_NOT_CONSTANT = Long.MIN_VALUE;
    // Verdict on what one lateral body layer does to the single row a scalar
    // count emits: the row provably survives, it provably goes, or it cannot be
    // decided at compile time. Introduced for LIMIT, now applied to every layer
    // that could remove the aggregate row.
    private static final int OUTER_REF_HIDDEN_BELOW = -1;
    private static final int OUTER_REF_VISIBLE_PROJECTED = 1;
    private static final int OUTER_REF_VISIBLE_WILDCARD = 0;
    private static final int ROW_DROPPED = 1;
    private static final int ROW_KEPT = 0;
    private static final int ROW_UNPROVABLE = 2;
    private static final int SCALAR_BODY_NONE = 0;
    private static final int SCALAR_BODY_PLAIN = 1;
    private static final int SCALAR_BODY_ZERO_ON_EMPTY = 2;
    private static final int TEMPLATE_NODE_BUDGET = 10_000;
    private static final byte TERMINATE_AT_NESTED = 2;
    private static final byte TERMINATE_DESCEND = 3;
    private static final byte TERMINATE_HERE = 1;
    private static final byte TERMINATE_SKIP = 0;
    // the tag that pushDownOuterRefsForJoinBranch() leaves for the caller: the outer-ref columns of
    // the copy of the outer-ref join in the branch, as the branch projects them, one per outer column
    private final ObjList<ExpressionNode> branchTag = new ObjList<>();
    private final LowerCaseCharSequenceIntHashMap carrierAliasSequenceMap;
    private final LowerCaseCharSequenceHashSet carrierAliases;
    private final ObjList<IQueryModel> carrierChain;
    private final CharacterStore characterStore;
    private final ObjList<ExpressionNode> correlatedPreds = new ObjList<>();
    private final ObjHashSet<IQueryModel> correlatedSetOpWrappers = new ObjHashSet<>();
    // Union-find parent/size array for buildLayerEqualityClasses(): a non-negative entry holds
    // a parent id, and a negative entry holds the negated component size of a root.
    private final IntList equatedColumnParents = new IntList(EQUATED_COLUMNS_INITIAL_CAPACITY);
    private final ObjectPool<ExpressionNode> expressionNodePool;
    private final FunctionParser functionParser;
    private final ObjList<ExpressionNode> groupingCols;
    private final ObjList<ExpressionNode> innerJoinCorrelated = new ObjList<>();
    private final ObjList<ExpressionNode> innerJoinNonCorrelated = new ObjList<>();
    // the conjuncts of the criteria of a join whose outer-ref join Pass 3 removes, see liftJoinCriteria()
    private final ObjList<ExpressionNode> joinCriteriaConjuncts = new ObjList<>();
    // outer-ref column -> the column that WHERE equates it with in a layer above the data source
    // layer, see tryEliminateOuterRefInBranch()
    private final LowerCaseCharSequenceObjHashMap<CharSequence> layerEqualities = new LowerCaseCharSequenceObjHashMap<>();
    private final LayerAllColumnTypes layerAllColumnTypes = new LayerAllColumnTypes();
    private final LayerNullRowColumnTypes layerNullRowColumnTypes = new LayerNullRowColumnTypes();
    // the lateral joins whose criteria hold binding placeholders, see bindLiftedJoinCriteria()
    private final ObjList<IQueryModel> liftBindingJoinModels = new ObjList<>();
    // per binding placeholder, see liftBindingToken(): the FROM clause that the lifted column reads and
    // the column as the body reads it there
    private final ObjList<IQueryModel> liftBindingScopes = new ObjList<>();
    private final ObjList<CharSequence> liftBindingSources = new ObjList<>();
    // per hidden column that attachLiftCarriers() adds once the rewrite is done: the layer, the column
    // it reads at the position of the column in the query, and the source and the scope of the lifted
    // column that it passes on
    private final ObjList<CharSequence> liftCarrierAsts = new ObjList<>();
    private final ObjList<IQueryModel> liftCarrierLayers = new ObjList<>();
    private final IntList liftCarrierPositions = new IntList();
    private final ObjList<IQueryModel> liftCarrierScopes = new ObjList<>();
    private final ObjList<CharSequence> liftCarrierSources = new ObjList<>();
    private final LowerCaseCharSequenceHashSet liftedOuterRefAliases = new LowerCaseCharSequenceHashSet();
    private final ObjList<ExpressionNode> nonCorrelatedPreds = new ObjList<>();
    // the conjuncts of the filter that hasNullRejectingConjunct() reads
    private final ObjList<ExpressionNode> nullRejectionConjuncts = new ObjList<>();
    private final SqlOptimiser optimiser;
    private final IntList orderByDirSave;
    private final ObjList<ExpressionNode> orderBySave;
    private final ObjList<CharSequence> outerAliasSaveStack;
    // outer column token -> disambiguated suffix when createColumnAlias() had to
    // rename a duplicate unqualified outer column name (empty on the common path)
    private final LowerCaseCharSequenceObjHashMap<CharSequence> outerColSuffix = new LowerCaseCharSequenceObjHashMap<>();
    private final ObjList<ExpressionNode> outerCols;
    // the outer-ref join that decorrelate() creates for each lateral join, as opposed to its copies
    private final ObjList<IQueryModel> mainOuterRefJoins = new ObjList<>();
    // Active enclosing lateral scopes during Pass 1b (reduceNullRejectedOuterJoins()), indexed by
    // lateralDepth - 1, so isSafeInequalityOtherOperand() / isThrowingOtherOutside() can resolve outer
    // column types without treating CHAR or VARCHAR outer columns as safe against numeric columns.
    private final IntList outerReductionJoinIndexes = new IntList();
    private final ObjList<IQueryModel> outerReductionModels = new ObjList<>();
    // the join models of the sub-queries of wrapWithOuterRefCopy()
    private final ObjList<IQueryModel> outerRefCopyWrappers = new ObjList<>();
    // the layers that rename the columns of the sub-query of a copy of an outer-ref join, see cloneOuterRef()
    private final ObjHashSet<IQueryModel> outerRefRenamingLayers = new ObjHashSet<>();
    private final LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias;
    // the copy of an outer-ref join that pushDownPerSidePush() joins into the only branch of a body that
    // takes one, whose columns the lateral join reads in place of the outer-ref join
    private final ObjList<IQueryModel> perSideOuterRefJoins = new ObjList<>();
    private final ObjectPool<QueryColumn> queryColumnPool;
    private final ObjectPool<QueryModel> queryModelPool;
    private final ObjectPool<QueryModelWrapper> queryModelWrapperPool;
    // pairs of the index and the type as written of each join that reduceLayerOuterJoins() planned as an
    // INNER join, so that it can restore them
    private final IntList reducedJoinIndexes = new IntList();
    // conjuncts of the criteria of an outer-ref join that Pass 3 moves into the criteria of the
    // lateral join when it removes the outer-ref join, see tryEliminateOuterRefInBranch()
    // the shared sub-queries of sharedModels that the FROM clauses hold themselves, see rehomeSharedSubqueries()
    private final ObjHashSet<QueryModel> rehomedSubqueries = new ObjHashSet<>();
    private final ObjList<ExpressionNode> residualConjuncts = new ObjList<>();
    private final ObjHashSet<IQueryModel> scalarSetOpWrappers = new ObjHashSet<>();
    private final ObjHashSet<QueryModel> sharedModels = new ObjHashSet<>();
    private final LowerCaseCharSequenceIntHashMap siblingAliasIndexes = new LowerCaseCharSequenceIntHashMap();
    private final ArrayDeque<ExpressionNode> sqlNodeStack;
    private final ArrayDeque<ExpressionNode> sqlNodeStack2;
    // outer column -> the tag column that an ON clause reads it from, see terminateWithTaggedPrefix()
    private final LowerCaseCharSequenceObjHashMap<CharSequence> tagAliasMap = new LowerCaseCharSequenceObjHashMap<>();
    // scratch list of outer-ref join columns passed to alignToTaggedPrefix()
    private final ObjList<ExpressionNode> outerRefTagCols = new ObjList<>();
    // copies of an outer-ref join in correlated sub-queries whose columns the joins after the
    // sub-query read as its tag, see terminateWithTaggedPrefix()
    private final ObjList<IQueryModel> tagSourceOuterRefJoins = new ObjList<>();
    // Subset of tagSourceOuterRefJoins feeding a FULL JOIN coalesced tag: Pass 3 may eliminate such
    // a copy only when every substituted inner column has the exact same non-SYMBOL type as the
    // outer column, preserving identical types and a single SharedPrimary SymbolTable across sides.
    private final ObjList<IQueryModel> fullJoinTagSourceOuterRefJoins = new ObjList<>();
    // Per-layer lift-binding map for tryEliminateOuterRefInBranch() upper-layer rewriting.
    private final LowerCaseCharSequenceObjHashMap<CharSequence> upperLayerLiftMap = new LowerCaseCharSequenceObjHashMap<>();
    // Scratch set for duplicate-alias collision checks in resolveColumnTypeInLayer().
    private final LowerCaseCharSequenceHashSet typeResolveSeenAliases = new LowerCaseCharSequenceHashSet();
    // Scratch set for inner hidden tag columns masked by an intervening wildcard in forwardExportedInnerTagColumns().
    private final LowerCaseCharSequenceHashSet hiddenInnerTagCols = new LowerCaseCharSequenceHashSet();
    // the tags of the rows that the active calls of terminateWithTaggedPrefix() have joined so far,
    // one frame per call, as a call pushes branches down into layers that make calls of their own
    private final ObjList<TaggedPrefix> tagStack = new ObjList<>();
    private final ObjList<QueryColumn> templateBuffer;
    private final ObjHashSet<IQueryModel> uncorrelatedSetOpWrappers = new ObjHashSet<>();
    private final ObjectPool<WindowExpression> windowExpressionPool;
    private final ObjList<IQueryModel> wrapperKeyLayers = new ObjList<>();
    private int carrierId;
    // Maps each distinct column token in buildLayerEqualityClasses() to its dense union-find id.
    private LowerCaseCharSequenceIntHashMap equatedColumnIds =
            new LowerCaseCharSequenceIntHashMap(EQUATED_COLUMNS_INITIAL_CAPACITY);
    private long equatedColumnScans;
    private int fullTagId;
    private boolean hasAggregateLeaf;
    private boolean hasCorrelation;
    private boolean hasSkippedCountTemplate;
    private boolean hasZeroOnEmptyLeaf;
    private boolean isScalarBodyDroppedByLimit;
    private int outerRefId;
    private int tagStackDepth;
    // set by scalarAggregateBodyKind when the body carries a filter that must be lifted
    // into the guard rather than left to run inside the body; read immediately by
    // the caller, which copies it before any nested call can overwrite it
    private boolean scalarCountFilterLiftable;
    // guard for the lateral body currently being decorrelated; see accumulateScalarCountGuard
    private ExpressionNode scalarCountGuard;
    // set when a run-time LIMIT reads an outer column: such a guard cannot be
    // evaluated in the outer projection, so a scalar-count body must be rejected
    private ExpressionNode scalarCountGuardBlocker;
    // set once the push-down descent crosses an aggregation layer: a LIMIT below
    // the aggregate only caps its input and can never drop the aggregate row, so
    // it must not enter the guard (a run-time 0 would masquerade as NULL)
    private boolean scalarCountGuardDisarmed;
    private int templateNodeBudget;
    // truth interval of the wrapper predicate currently being analysed, over the
    // count column's domain; written by truthIntervalOf
    private long truthHi;
    private long truthLo;

    LateralJoinRewriter(
            SqlOptimiser optimiser,
            CharacterStore characterStore,
            LowerCaseCharSequenceHashSet tempCarrierAliases,
            LowerCaseCharSequenceIntHashMap tempCarrierAliasSequenceMap,
            ObjectPool<ExpressionNode> expressionNodePool,
            ObjectPool<QueryColumn> queryColumnPool,
            ObjectPool<QueryModel> queryModelPool,
            ObjectPool<QueryModelWrapper> queryModelWrapperPool,
            ObjectPool<WindowExpression> windowExpressionPool,
            ArrayDeque<ExpressionNode> sqlNodeStack,
            ArrayDeque<ExpressionNode> sqlNodeStack2,
            FunctionParser functionParser,
            ObjList<ExpressionNode> tempGroupingCols,
            ObjList<ExpressionNode> tempOuterCols,
            ObjList<ExpressionNode> tempOrderBySave,
            IntList tempOrderByDirSave,
            LowerCaseCharSequenceObjHashMap<CharSequence> tempOuterToInnerAlias,
            ObjList<CharSequence> tempOuterAliasSaveStack,
            ObjList<IQueryModel> tempCarrierChain,
            ObjList<QueryColumn> tempTemplateBuffer
    ) {
        this.optimiser = optimiser;
        this.carrierAliases = tempCarrierAliases;
        this.carrierAliasSequenceMap = tempCarrierAliasSequenceMap;
        this.characterStore = characterStore;
        this.expressionNodePool = expressionNodePool;
        this.queryColumnPool = queryColumnPool;
        this.queryModelPool = queryModelPool;
        this.queryModelWrapperPool = queryModelWrapperPool;
        this.windowExpressionPool = windowExpressionPool;
        this.sqlNodeStack = sqlNodeStack;
        this.sqlNodeStack2 = sqlNodeStack2;
        this.functionParser = functionParser;
        this.groupingCols = tempGroupingCols;
        this.outerCols = tempOuterCols;
        this.orderBySave = tempOrderBySave;
        this.orderByDirSave = tempOrderByDirSave;
        this.outerToInnerAlias = tempOuterToInnerAlias;
        this.outerAliasSaveStack = tempOuterAliasSaveStack;
        this.carrierChain = tempCarrierChain;
        this.templateBuffer = tempTemplateBuffer;
    }

    @Override
    public void clear() {
        branchTag.clear();
        carrierAliases.clear();
        carrierAliasSequenceMap.clear();
        carrierChain.clear();
        carrierId = 0;
        correlatedPreds.clear();
        correlatedSetOpWrappers.clear();
        clearEquatedColumns();
        fullJoinTagSourceOuterRefJoins.clear();
        fullTagId = 0;
        innerJoinCorrelated.clear();
        innerJoinNonCorrelated.clear();
        joinCriteriaConjuncts.clear();
        nonCorrelatedPreds.clear();
        nullRejectionConjuncts.clear();
        layerEqualities.clear();
        layerAllColumnTypes.clear();
        layerNullRowColumnTypes.clear();
        liftBindingJoinModels.clear();
        liftBindingScopes.clear();
        liftBindingSources.clear();
        liftCarrierAsts.clear();
        liftCarrierLayers.clear();
        liftCarrierPositions.clear();
        liftCarrierScopes.clear();
        liftCarrierSources.clear();
        liftedOuterRefAliases.clear();
        mainOuterRefJoins.clear();
        outerAliasSaveStack.clear();
        if (outerColSuffix.size() > 0) {
            outerColSuffix.clear();
        }
        outerReductionJoinIndexes.clear();
        outerReductionModels.clear();
        outerRefCopyWrappers.clear();
        outerRefRenamingLayers.clear();
        outerRefTagCols.clear();
        perSideOuterRefJoins.clear();
        reducedJoinIndexes.clear();
        rehomedSubqueries.clear();
        residualConjuncts.clear();
        hasAggregateLeaf = false;
        hasCorrelation = false;
        hasSkippedCountTemplate = false;
        hasZeroOnEmptyLeaf = false;
        isScalarBodyDroppedByLimit = false;
        outerRefId = 0;
        scalarCountFilterLiftable = false;
        scalarCountGuard = null;
        scalarCountGuardBlocker = null;
        scalarCountGuardDisarmed = false;
        scalarSetOpWrappers.clear();
        sharedModels.clear();
        siblingAliasIndexes.clear();
        tagAliasMap.clear();
        tagSourceOuterRefJoins.clear();
        tagStackDepth = 0;
        templateBuffer.clear();
        templateNodeBudget = 0;
        uncorrelatedSetOpWrappers.clear();
        if (hiddenInnerTagCols.size() > 0) {
            hiddenInnerTagCols.clear();
        }
        if (typeResolveSeenAliases.size() > 0) {
            typeResolveSeenAliases.clear();
        }
        if (upperLayerLiftMap.size() > 0) {
            upperLayerLiftMap.clear();
        }
    }

    public void rewrite(IQueryModel model, SqlExecutionContext sqlExecutionContext) throws SqlException {
        correlatedSetOpWrappers.clear();
        fullJoinTagSourceOuterRefJoins.clear();
        fullTagId = 0;
        mainOuterRefJoins.clear();
        outerAliasSaveStack.clear();
        if (outerColSuffix.size() > 0) {
            outerColSuffix.clear();
        }
        outerReductionJoinIndexes.clear();
        outerReductionModels.clear();
        outerRefCopyWrappers.clear();
        perSideOuterRefJoins.clear();
        scalarSetOpWrappers.clear();
        tagSourceOuterRefJoins.clear();
        uncorrelatedSetOpWrappers.clear();
        if (!model.isOptimisable()) {
            return;
        }

        // Pass 1 (top-down): tag correlated refs with lateralDepth
        // and collect correlated columns per lateral join model
        if (analyzeCorrelation(model, 0)) {
            // Pass 1b (top-down): plan each RIGHT or FULL join of a LATERAL body whose filter drops
            // the rows that it NULL-extends as an INNER join, see reduceNullRejectedOuterJoins()
            reduceNullRejectedOuterJoins(model, 0, sqlExecutionContext);
            outerRefId = 0;
            // Pass 2 (bottom-up): decorrelate each lateral join.
            // Input:
            //   SELECT o.id, sub.cnt FROM orders o
            //   JOIN LATERAL (SELECT count(*) AS cnt FROM trades
            //                 WHERE order_id = o.id) sub
            // Output:
            //   SELECT o.id, sub.cnt FROM orders o
            //   JOIN (SELECT __qdb_outer_ref__0_id, count(*) AS cnt
            //         FROM trades
            //         CROSS JOIN (SELECT DISTINCT id FROM orders) __qdb_outer_ref__0
            //         WHERE order_id = __qdb_outer_ref__0.__qdb_outer_ref__0_id
            //         GROUP BY __qdb_outer_ref__0_id) sub
            //     ON sub.__qdb_outer_ref__0_id = o.id
            decorrelate(model, 0, null, sqlExecutionContext);
            // Pass 3 (top-down): eliminate __qdb_outer_ref__ where possible.
            // From the alignment criterion sub.__qdb_outer_ref__0_id = o.id,
            // derives __qdb_outer_ref__0_id ≡ order_id, rewrites all refs,
            // and removes the __qdb_outer_ref__0 join model:
            //   SELECT o.id, sub.cnt FROM orders o
            //   JOIN (SELECT order_id, count(*) AS cnt
            //         FROM trades
            //         WHERE order_id = order_id  -- tautology, removed later
            //         GROUP BY order_id) sub
            //     ON sub.order_id = o.id
            tryEliminateOuterRefs(model, null);
            rehomeSharedSubqueries(model);
            attachLiftCarriers();
        }
    }

    @TestOnly
    int getEquatedColumnCapacityForTesting() {
        return equatedColumnIds.getKeyCount() + equatedColumnParents.capacity();
    }

    @TestOnly
    int getEquatedColumnReferenceCountForTesting() {
        return equatedColumnIds.size();
    }

    @TestOnly
    long getEquatedColumnScansForTesting() {
        return equatedColumnScans;
    }

    // Classifies what a LIMIT does to a body that produces exactly one row
    // (a bare scalar count). The single row sits at position 1, and QuestDB's
    // LIMIT lo,hi selects the half-open row range (lo, hi].
    private static int classifyLateralLimit(ExpressionNode limitLo, ExpressionNode limitHi) {
        if (limitLo == null && limitHi == null) {
            return ROW_KEPT;
        }
        final long lo = constLimitValue(limitLo);
        final long hi = constLimitValue(limitHi);
        if (lo == LIMIT_NOT_CONSTANT || hi == LIMIT_NOT_CONSTANT) {
            return ROW_UNPROVABLE;
        }
        if (limitHi == null) {
            // negative limit keeps the last |lo| rows, which for a one-row body is the row
            return lo == 0 ? ROW_DROPPED : ROW_KEPT;
        }
        if (limitLo == null) {
            return hi == 0 ? ROW_DROPPED : ROW_KEPT;
        }
        if (lo < 0 || hi < 0) {
            // negative two-sided windows are rejected by compensateLimit
            return ROW_UNPROVABLE;
        }
        return (lo <= 0 && hi >= 1) ? ROW_KEPT : ROW_DROPPED;
    }

    private static boolean compare(int op, long l, long r) {
        return switch (op) {
            case CMP_EQ -> l == r;
            case CMP_NE -> l != r;
            case CMP_LT -> l < r;
            case CMP_LE -> l <= r;
            case CMP_GT -> l > r;
            default -> l >= r;
        };
    }

    private static int comparisonOp(CharSequence token) {
        if (Chars.equals(token, "=")) {
            return CMP_EQ;
        }
        if (Chars.equals(token, "!=") || Chars.equals(token, "<>")) {
            return CMP_NE;
        }
        if (Chars.equals(token, "<")) {
            return CMP_LT;
        }
        if (Chars.equals(token, "<=")) {
            return CMP_LE;
        }
        if (Chars.equals(token, ">")) {
            return CMP_GT;
        }
        return Chars.equals(token, ">=") ? CMP_GE : CMP_NONE;
    }

    // QuestDB parses `LIMIT -N` as unary minus applied to a CONSTANT, never as a
    // CONSTANT carrying a signed token, so the sign must be folded explicitly.
    // Same node shape SqlOptimiser relies on for its negative-limit rewrite.
    private static long constLimitValue(ExpressionNode limit) {
        if (limit == null) {
            return 0;
        }
        if (limit.type == ExpressionNode.OPERATION
                && limit.paramCount == 1
                && limit.lhs == null
                && limit.rhs != null
                && Chars.equals(limit.token, '-')) {
            final long v = constLimitValue(limit.rhs);
            return v == LIMIT_NOT_CONSTANT ? LIMIT_NOT_CONSTANT : -v;
        }
        if (limit.type != ExpressionNode.CONSTANT) {
            return LIMIT_NOT_CONSTANT;
        }
        try {
            // a bare CONSTANT token is unsigned, so this can never return the sentinel
            return Numbers.parseLong(limit.token);
        } catch (NumericException ignored) {
            return LIMIT_NOT_CONSTANT;
        }
    }

    private static long constOperand(ExpressionNode node) {
        if (node == null) {
            return LIMIT_NOT_CONSTANT;
        }
        if (node.type != ExpressionNode.CONSTANT && !isUnaryMinusConstant(node)) {
            return LIMIT_NOT_CONSTANT;
        }
        return constLimitValue(node);
    }

    private static LowerCaseCharSequenceIntHashMap ensureCorrelatedColumnSet(
            ObjList<LowerCaseCharSequenceIntHashMap> correlatedColumns,
            int index
    ) {
        if (correlatedColumns.size() <= index) {
            correlatedColumns.extendAndSet(index, new LowerCaseCharSequenceIntHashMap());
        }
        LowerCaseCharSequenceIntHashMap set = correlatedColumns.getQuick(index);
        if (set == null) {
            set = new LowerCaseCharSequenceIntHashMap();
            correlatedColumns.setQuick(index, set);
        }
        return set;
    }

    static void excludeGeneratedColumnsFromWildcard(IQueryModel model) {
        ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn column = columns.getQuick(i);
            if (column.isGenerated()) {
                column.setIncludeIntoWildcard(false);
            }
        }

        ObjList<CharSequence> aliases = model.getAliasToColumnMap().keys();
        for (int i = 0, n = aliases.size(); i < n; i++) {
            CharSequence alias = aliases.getQuick(i);
            if (alias != null) {
                QueryColumn column = model.getAliasToColumnMap().get(alias);
                if (column != null && column.isGenerated()) {
                    column.setIncludeIntoWildcard(false);
                }
            }
        }
    }

    // Returns the outer-ref operand of an equality that scanWhereForOuterRefEqualities() maps, such as
    // `x = __qdb_outer_ref__0_x`, or null for any other conjunct. The other operand is the column
    // that the mapping makes the equivalent of the outer-ref column.
    private static ExpressionNode findMappedOuterRefOperand(ExpressionNode node, CharSequence outerRefAlias) {
        if (Chars.equals(node.token, "=")) {
            if (isOuterRefToken(node.lhs, outerRefAlias) && isSimpleColumnRef(node.rhs)) {
                return node.lhs;
            }
            if (isOuterRefToken(node.rhs, outerRefAlias) && isSimpleColumnRef(node.lhs)) {
                return node.rhs;
            }
        }
        return null;
    }

    // operand swap: `k < count` becomes `count > k`
    private static int flipComparison(int op) {
        return switch (op) {
            case CMP_LT -> CMP_GT;
            case CMP_LE -> CMP_GE;
            case CMP_GT -> CMP_LT;
            case CMP_GE -> CMP_LE;
            default -> op;
        };
    }

    // Returns the type of the column that the literal names when it is a column of the first table of the layer
    // or of a table of an INNER or CROSS join of it, see getTableColumnType(), and -1 otherwise
    private static int getInnerTableColumnType(IQueryModel layer, ExpressionNode node) {
        // Pass 2 already rewrote every outer reference before Pass 3 runs
        assert node != null && node.type == ExpressionNode.LITERAL && node.lateralDepth == 0;
        final CharSequence token = node.token;
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        if (dot < 1) {
            return -1;
        }
        final int index = layer.getModelAliasIndex(token, 0, dot);
        if (index < 0) {
            return -1;
        }
        final IQueryModel table = layer.getJoinModels().getQuick(index);
        if (index > 0) {
            final int joinType = table.getJoinType();
            if (joinType != IQueryModel.JOIN_INNER && joinType != IQueryModel.JOIN_CROSS) {
                return -1;
            }
        }
        if (table.getTableNameExpr() == null) {
            return -1;
        }
        final QueryColumn column = table.getAliasToColumnMap().get(token, dot + 1, token.length());
        return column != null ? column.getColumnType() : -1;
    }

    // Returns the type of the column that the literal names when it is a column of a table of the layer at an
    // index from lo to hi, and -1 otherwise: for an outer column, which Pass 1 tags with its lateralDepth, for a
    // column without the alias of its table, and for a column of a sub-query, whose type only the code generator
    // knows. Before rewriteSelectClause(), a table of a layer holds the columns of its metadata, with their
    // types, and the SELECT list of the layer sits in a model above it.
    private static int getTableColumnType(IQueryModel layer, ExpressionNode node, int lo, int hi) {
        // the callers pass an operand of a comparison or BETWEEN, or a literal of a conjunct
        assert node != null;
        if (node.type != ExpressionNode.LITERAL || node.lateralDepth != 0) {
            return -1;
        }
        return getTableColumnTypeUncheckedDepth(layer, node, lo, hi);
    }

    private static int getTableColumnTypeUncheckedDepth(IQueryModel layer, ExpressionNode node, int lo, int hi) {
        final CharSequence token = node.token;
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        if (dot < 1) {
            return -1;
        }
        final int index = layer.getModelAliasIndex(token, 0, dot);
        if (index < lo || index > hi) {
            return -1;
        }
        final IQueryModel table = layer.getJoinModels().getQuick(index);
        if (table.getTableNameExpr() == null) {
            return -1;
        }
        final QueryColumn column = table.getAliasToColumnMap().get(token, dot + 1, token.length());
        return column != null ? column.getColumnType() : -1;
    }

    private static boolean hasBareWildcard(ObjList<QueryColumn> columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            ExpressionNode ast = columns.getQuick(i).getAst();
            if (ast != null && ast.isWildcard() && Chars.equals(ast.token, "*")) {
                return true;
            }
        }
        return false;
    }

    // True when the expression calls the function of the name
    private static boolean hasFunction(ExpressionNode node, CharSequence name) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.FUNCTION && Chars.equalsIgnoreCase(node.token, name)) {
            return true;
        }
        if (node.paramCount < 3) {
            return hasFunction(node.lhs, name) || hasFunction(node.rhs, name);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasFunction(node.args.getQuick(i), name)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasSubQuery(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.QUERY) {
            return true;
        }
        if (hasSubQuery(node.lhs) || hasSubQuery(node.rhs)) {
            return true;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasSubQuery(node.args.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // True when a FULL join appears in joinModels[fromIndex..lastNullingJoin] before any RIGHT join
    // resets the active tag to its own slave. Only tag sources that can reach such a FULL join need
    // a nullable INT presence marker.
    private static boolean hasFullJoinBeforeReset(ObjList<IQueryModel> joinModels, int fromIndex, int lastNullingJoin) {
        for (int i = fromIndex; i <= lastNullingJoin; i++) {
            final int joinType = joinModels.getQuick(i).getJoinType();
            if (joinType == IQueryModel.JOIN_FULL_OUTER) {
                return true;
            }
            if (joinType == IQueryModel.JOIN_RIGHT_OUTER) {
                return false;
            }
        }
        return false;
    }

    // True when layer has a RIGHT, FULL or SPLICE join at or after jm in its FROM clause.
    private static boolean hasMasterNullingJoinAtOrAfter(IQueryModel layer, IQueryModel jm) {
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        final int lastNulling = lastMasterNullingJoin(joinModels);
        if (lastNulling < 1) {
            return false;
        }
        for (int i = 0; i <= lastNulling; i++) {
            if (joinModels.getQuick(i) == jm) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasZeroOnEmptyAggregate(ExpressionNode node) {
        if (node == null || node.windowExpression != null || node.type == ExpressionNode.QUERY) {
            return false;
        }
        if (isZeroOnEmptyAggregate(node)) {
            return true;
        }
        if (node.paramCount < 3) {
            return hasZeroOnEmptyAggregate(node.lhs) || hasZeroOnEmptyAggregate(node.rhs);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasZeroOnEmptyAggregate(node.args.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // True for an equality that pushDownOuterRefsForJoinBranch() adds to the ON clause of a
    // correlated sub-query branch: <branch>.<clone column> = <outer-ref column>
    // Inserts the join model into the FROM clause of the layer at index, and registers the aliases of
    // it and of the join models it shifts
    private static void insertJoinModel(IQueryModel layer, IQueryModel joinModel, int index) {
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        joinModels.add(joinModel);
        for (int i = joinModels.size() - 1; i > index; i--) {
            joinModels.setQuick(i, joinModels.getQuick(i - 1));
        }
        joinModels.setQuick(index, joinModel);
        if (joinModel.getAlias() != null) {
            layer.addModelAliasIndex(joinModel.getAlias(), index);
        }
        for (int i = index + 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel shifted = joinModels.getQuick(i);
            final ExpressionNode shiftedAlias = shifted.getAlias() != null ? shifted.getAlias() : shifted.getTableNameExpr();
            if (shiftedAlias != null) {
                layer.getModelAliasIndexes().put(shiftedAlias.token, i);
            }
        }
    }

    private static boolean isCountAggregate(ExpressionNode node) {
        return node != null
                && node.type == ExpressionNode.FUNCTION
                && node.windowExpression == null
                && Chars.equalsIgnoreCase(node.token, "count");
    }

    // True when the rows emitted by joinModel can be NULL-extended before selectModel evaluates
    // its projection: either joinModel itself NULL-extends its right side (e.g. LEFT JOIN LATERAL),
    // or a later RIGHT/FULL/SPLICE join in joinLayer (or selectModel when selectModel is the parent
    // of joinLayer) NULL-extends joinModel. Lifting an outer-ref SELECT expression into selectModel
    // is unsound in either case because it evaluates against the live outer row or non-NULL branches
    // (such as CASE ... ELSE 0 or coalesce) instead of NULL-extending to NULL.
    private static boolean isLateralOutputNullable(
            IQueryModel joinLayer,
            IQueryModel joinModel,
            IQueryModel selectModel
    ) {
        if (joinModel != null) {
            final int joinType = joinModel.getJoinType();
            if (joinType != IQueryModel.JOIN_INNER && joinType != IQueryModel.JOIN_CROSS) {
                return true;
            }
            if (joinLayer != null) {
                final ObjList<IQueryModel> joinModels = joinLayer.getJoinModels();
                final int lastNulling = lastMasterNullingJoin(joinModels);
                if (lastNulling > 0) {
                    for (int i = 1; i < lastNulling; i++) {
                        if (joinModels.getQuick(i) == joinModel) {
                            return true;
                        }
                    }
                }
            }
        }
        return selectModel != null
                && selectModel != joinLayer
                && lastMasterNullingJoin(selectModel.getJoinModels()) > 0;
    }

    // True for a RIGHT, FULL or SPLICE join, which emits rows that it NULL-extends on its master side
    private static boolean isMasterNullingJoin(int joinType) {
        return isRightOrFullJoin(joinType) || joinType == IQueryModel.JOIN_SPLICE;
    }

    // True when the node is a column of a table of the layer at an index from lo to hi, see
    // getTableColumnType(), whose type has NULL
    private static boolean isNullableColumn(IQueryModel layer, ExpressionNode node, int lo, int hi) {
        final int columnType = getTableColumnType(layer, node, lo, hi);
        return columnType >= 0 && !isTypeWithoutNull(columnType);
    }

    private static boolean isOuterRefToken(ExpressionNode node, CharSequence outerRefAlias) {
        return node != null
                && node.type == ExpressionNode.LITERAL
                && matchesOuterRefAlias(node.token, outerRefAlias);
    }

    private static boolean hasAliasQuoteOrDot(CharSequence alias) {
        return Chars.indexOf(alias, '"') >= 0
                || Chars.indexOf(alias, '\'') >= 0
                || Chars.indexOfLastUnquoted(alias, '.') >= 0;
    }

    // True when `cols` contains a wildcard that expands the relation leading to `outerRefJmIndex`
    // in `dataSourceLayer`: bare `*`, `<outerRefAlias>.*` when `below == dataSourceLayer`, or
    // `<firstRel>.*` matching `below.getJoinModels().getQuick(0)` when `below != dataSourceLayer`.
    private static boolean expandsOuterRefPath(
            ObjList<QueryColumn> cols,
            IQueryModel below,
            IQueryModel dataSourceLayer,
            int outerRefJmIndex
    ) {
        if (below == null) {
            return false;
        }
        final int relation = below == dataSourceLayer ? outerRefJmIndex : 0;
        for (int i = 0, n = cols.size(); i < n; i++) {
            final ExpressionNode ast = cols.getQuick(i).getAst();
            if (ast != null && ast.isWildcard() && isWildcardOf(ast, relation, below)) {
                return true;
            }
        }
        return false;
    }

    // Classifies how `column` propagates from `from` (inclusive) down to `dataSourceLayer` (exclusive):
    // - OUTER_REF_VISIBLE_PROJECTED: visibly projected by an intermediate layer (read by name)
    // - OUTER_REF_VISIBLE_WILDCARD: every layer from `from` to `dataSourceLayer` is flat or expands
    //   the path to `dataSourceLayer` without hiding `column`
    // - OUTER_REF_HIDDEN_BELOW: an intermediate layer drops or hides `column` (explicit non-wildcard
    //   projection, non-matching qualified wildcard, `includeIntoWildcard == false`, or `outerRefWildcardExcluded`)
    private static int outerRefVisibilityBelow(
            CharSequence column,
            IQueryModel from,
            IQueryModel dataSourceLayer,
            int outerRefJmIndex,
            boolean startsBehindWildcard
    ) {
        boolean crossedWildcard = startsBehindWildcard;
        for (IQueryModel m = from; m != dataSourceLayer; m = m.getNestedModel()) {
            final QueryColumn qc = m.getAliasToColumnMap().get(column);
            if (qc != null) {
                return (!crossedWildcard
                        || (qc.isIncludeIntoWildcard() && (!qc.isGenerated() || !m.isOuterRefWildcardExcluded())))
                        ? OUTER_REF_VISIBLE_PROJECTED
                        : OUTER_REF_HIDDEN_BELOW;
            }
            final ObjList<QueryColumn> cols = m.getBottomUpColumns();
            if (cols.size() > 0) {
                if (!expandsOuterRefPath(cols, m.getNestedModel(), dataSourceLayer, outerRefJmIndex)
                        || (crossedWildcard && m.isOuterRefWildcardExcluded())) {
                    return OUTER_REF_HIDDEN_BELOW;
                }
                crossedWildcard = true;
            }
        }
        return OUTER_REF_VISIBLE_WILDCARD;
    }

    private static boolean isProjectedBelow(
            CharSequence column,
            IQueryModel from,
            IQueryModel dataSourceLayer,
            int outerRefJmIndex
    ) {
        return outerRefVisibilityBelow(column, from, dataSourceLayer, outerRefJmIndex, false) == OUTER_REF_VISIBLE_PROJECTED;
    }

    // True for an INNER, CROSS, LEFT, RIGHT or FULL join, which pairs the rows by its ON clause alone, see
    // reduceLayerOuterJoins()
    private static boolean isRelationalJoin(int joinType) {
        return switch (joinType) {
            case IQueryModel.JOIN_INNER, IQueryModel.JOIN_CROSS, IQueryModel.JOIN_LEFT_OUTER,
                 IQueryModel.JOIN_RIGHT_OUTER, IQueryModel.JOIN_FULL_OUTER -> true;
            default -> false;
        };
    }

    private static boolean isRightOrFullJoin(int joinType) {
        return joinType == IQueryModel.JOIN_RIGHT_OUTER || joinType == IQueryModel.JOIN_FULL_OUTER;
    }

    private static boolean isSelfCountTemplate(QueryColumn template) {
        ExpressionNode ast = template.getAst();
        return ast != null
                && ast.type == ExpressionNode.FUNCTION
                && ast.paramCount == 2
                && Chars.equalsIgnoreCase(ast.token, "coalesce")
                && ast.lhs != null
                && ast.lhs.type == ExpressionNode.LITERAL
                && Chars.equalsIgnoreCase(ast.lhs.token, template.getAlias())
                && ast.rhs != null
                && ast.rhs.type == ExpressionNode.CONSTANT
                && Chars.equals(ast.rhs.token, "0");
    }

    // True for an equality of a column with itself, which = holds on every row, NULL included
    private static boolean isSelfEquality(ExpressionNode node) {
        return Chars.equals(node.token, "=")
                && node.lhs.type == ExpressionNode.LITERAL
                && node.rhs.type == ExpressionNode.LITERAL
                && Chars.equalsIgnoreCase(node.lhs.token, node.rhs.token);
    }

    private static boolean isSimpleColumnRef(ExpressionNode node) {
        return node != null && node.type == ExpressionNode.LITERAL;
    }

    // A constant SELECT with no FROM is parsed as long_sequence(1), the only
    // source whose cardinality is known here. A table could be empty or hold any
    // number of rows, and long_sequence(n) for any other n is not one row.
    private static boolean isSingleRowGenerator(ExpressionNode tableNameExpr) {
        return tableNameExpr.type == ExpressionNode.FUNCTION
                && Chars.equalsIgnoreCase(tableNameExpr.token, "long_sequence")
                && tableNameExpr.paramCount == 1
                && tableNameExpr.rhs != null
                && tableNameExpr.rhs.type == ExpressionNode.CONSTANT
                && constLimitValue(tableNameExpr.rhs) == 1;
    }

    // Returns whether the name, which starts at lo in the token, names a column of the table that the model reads.
    // Before rewriteSelectClause(), such a model holds the columns of the table alone, see
    // SqlOptimiser.copyColumnsFromMetadata(): the parser puts the SELECT list in the model around it.
    private static boolean isTableColumn(IQueryModel model, CharSequence token, int lo) {
        return model.getTableNameExpr() != null && !model.getAliasToColumnMap().excludes(token, lo, token.length());
    }

    private static boolean isTransparentWildcardProjection(IQueryModel model) {
        if (model.getJoinModels().size() > 1) {
            return false;
        }
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode ast = column.getAst();
            if (column.isIncludeIntoWildcard()
                    && ast != null
                    && ast.isWildcard()
                    && Chars.equals(ast.token, "*")) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTrivialJoinCondition(ExpressionNode condition) {
        return condition == null
                || (condition.type == ExpressionNode.CONSTANT
                && SqlKeywords.isTrueKeyword(condition.token));
    }

    private static boolean isUnaryMinusConstant(ExpressionNode node) {
        return node.type == ExpressionNode.OPERATION
                && node.paramCount == 1
                && node.lhs == null
                && node.rhs != null
                && Chars.equals(node.token, '-');
    }

    private static boolean isWildcard(ObjList<QueryColumn> cols) {
        for (int i = 0, n = cols.size(); i < n; i++) {
            if (cols.getQuick(i).getAst().isWildcard()) {
                return true;
            }
        }
        return false;
    }

    // True when the relation reads a table, or a table function, with a column of the name. A wildcard
    // includes every column of a table, while rewriteSelectClause() settles the wildcard columns of a
    // sub-query.
    private static boolean isWildcardColumnOfTable(IQueryModel relation, CharSequence name) {
        return relation.getNestedModel() == null && relation.getAliasToColumnNameMap().contains(name);
    }

    // True when the wildcard of a projection whose FROM clause is scope includes the relation at the
    // index: a bare wildcard includes every relation that a query can name a column of
    private static boolean isWildcardOf(ExpressionNode wildcard, int relation, IQueryModel scope) {
        final CharSequence token = wildcard.token;
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        return dot < 0 || scope.getModelAliasIndex(token, 0, dot) == relation;
    }

    // Returns the index of the last RIGHT, FULL or SPLICE join of the FROM clause, or 0 when it has none
    private static int lastMasterNullingJoin(ObjList<IQueryModel> joinModels) {
        for (int i = joinModels.size() - 1; i > 0; i--) {
            if (isMasterNullingJoin(joinModels.getQuick(i).getJoinType())) {
                return i;
            }
        }
        return 0;
    }

    // Returns the binding that the name stands for, see liftBindingToken(), or -1 when it is not a binding
    // placeholder
    private static int liftBindingId(CharSequence token) {
        final int lo = Chars.indexOfLastUnquoted(token, '.') + 1;
        final int hi = token.length();
        final int digitsLo = lo + LIFT_BINDING_PREFIX.length();
        if (digitsLo >= hi || !Chars.startsWith(token, lo, hi, LIFT_BINDING_PREFIX)) {
            return -1;
        }
        try {
            return Numbers.parseInt(token, digitsLo, hi);
        } catch (NumericException e) {
            return -1;
        }
    }

    private static boolean matchesOuterRefAlias(CharSequence token, CharSequence outerRefAlias) {
        return Chars.startsWith(token, outerRefAlias)
                && (token.length() == outerRefAlias.length()
                || !Character.isDigit(token.charAt(outerRefAlias.length())));
    }

    private static int negateComparison(int op) {
        return switch (op) {
            case CMP_EQ -> CMP_NE;
            case CMP_NE -> CMP_EQ;
            case CMP_LT -> CMP_GE;
            case CMP_LE -> CMP_GT;
            case CMP_GT -> CMP_LE;
            default -> CMP_LT;
        };
    }

    // Returns the start index of the unique column suffix after a leading
    // __qdb_outer_ref__<digits>_ prefix, or 0 when colName does not carry one.
    private static int outerRefSuffixStart(CharSequence colName) {
        if (!Chars.startsWith(colName, OUTER_REF_PREFIX)) {
            return 0;
        }
        int p = OUTER_REF_PREFIX.length();
        int n = colName.length();
        while (p < n && colName.charAt(p) >= '0' && colName.charAt(p) <= '9') {
            p++;
        }
        if (p < n && colName.charAt(p) == '_' && p + 1 < n) {
            return p + 1;
        }
        return 0;
    }

    // Returns the first layer from m down to scope that has a projection, or scope when none has. The nested
    // models of the layers of a LATERAL body lead down to scope. A layer without a projection passes on the
    // columns of the layer below, and one that joins relations passes on those of its first relation, which
    // the nested models chain through.
    private static IQueryModel projectionLayer(IQueryModel m, IQueryModel scope) {
        while (m != scope && m.getBottomUpColumns().size() == 0) {
            m = m.getNestedModel();
        }
        return m;
    }

    private static void promoteToLeftOuterJoin(IQueryModel joinModel) {
        final int joinType = joinModel.getJoinType();
        if (joinType == IQueryModel.JOIN_CROSS || joinType == IQueryModel.JOIN_INNER) {
            joinModel.setJoinType(IQueryModel.JOIN_LEFT_OUTER);
        }
    }

    private static void registerDataSourceAlias(IQueryModel parent, IQueryModel dataSource, int index) {
        ExpressionNode alias = dataSource.getAlias();
        if (alias == null) {
            alias = dataSource.getTableNameExpr();
        }
        if (alias != null) {
            parent.addModelAliasIndex(alias, index);
        }
    }

    private static void rejectNegativeLateralLimit(ExpressionNode limit) throws SqlException {
        final long v = constLimitValue(limit);
        if (v != LIMIT_NOT_CONSTANT && v < 0) {
            throw SqlException.position(limit.position)
                    .put("negative LIMIT is not supported in a correlated lateral sub-query");
        }
    }

    private static void restoreGeneratedColumnsInWildcard(IQueryModel model) {
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            if (column.isGenerated()) {
                column.setIncludeIntoWildcard(true);
            }
        }
        final ObjList<CharSequence> aliases = model.getAliasToColumnMap().keys();
        for (int i = 0, n = aliases.size(); i < n; i++) {
            final QueryColumn column = model.getAliasToColumnMap().get(aliases.getQuick(i));
            if (column.isGenerated()) {
                column.setIncludeIntoWildcard(true);
            }
        }
    }

    private static int toDegradedJoinType(int lateralJoinType) {
        return switch (lateralJoinType) {
            case IQueryModel.JOIN_LATERAL_INNER -> IQueryModel.JOIN_INNER;
            case IQueryModel.JOIN_LATERAL_LEFT -> IQueryModel.JOIN_LEFT_OUTER;
            case IQueryModel.JOIN_LATERAL_CROSS -> IQueryModel.JOIN_CROSS;
            default -> throw new AssertionError("unexpected lateral join type: " + lateralJoinType);
        };
    }

    private static CharSequence unqualify(CharSequence token) {
        int dotPos = Chars.indexOfLastUnquoted(token, '.');
        return dotPos > 0 ? token.subSequence(dotPos + 1, token.length()) : token;
    }

    // Returns the name under which the sub-query of wrapWithOuterRefCopy() takes the relation's place:
    // its alias or the name of its table, or null when it has neither
    private static ExpressionNode wrapAlias(IQueryModel relation) {
        if (relation.getAlias() != null) {
            return relation.getAlias();
        }
        final ExpressionNode tableName = relation.getTableNameExpr();
        return tableName != null && tableName.type == ExpressionNode.LITERAL ? tableName : null;
    }

    // Builds the row-1 evaluation of the row_number filter for one body layer and
    // ANDs it into the guard for the lateral body currently being rewritten.
    private void accumulateScalarCountGuard(ExpressionNode limitLo, ExpressionNode limitHi, boolean readsColumn) {
        if (limitLo == null && limitHi == null) {
            return;
        }
        if (scalarCountGuardDisarmed) {
            // below an aggregation layer: this LIMIT caps the aggregate's input,
            // not the aggregate row itself - the coalesce compensation stays valid
            // with no guard (and an outer-column LIMIT here needs no blocker)
            return;
        }
        if (classifyLateralLimit(limitLo, limitHi) != ROW_UNPROVABLE) {
            // compile-time decidable: scalarAggregateBodyKind already folded it, no guard needed
            return;
        }
        if (readsColumn) {
            // the guard lives in the outer projection, which carries only the query's
            // own columns; a LIMIT reading any column cannot be evaluated there
            if (scalarCountGuardBlocker == null) {
                scalarCountGuardBlocker = limitLo != null ? limitLo : limitHi;
            }
            return;
        }
        ExpressionNode layerGuard;
        if (limitHi != null && limitLo != null) {
            layerGuard = createBinaryOp("and",
                    createBinaryOp(">", rowOneConstant(), wrapRuntimeLimit(ExpressionNode.deepClone(expressionNodePool, limitLo))),
                    createBinaryOp("<=", rowOneConstant(), wrapRuntimeLimit(ExpressionNode.deepClone(expressionNodePool, limitHi))));
        } else {
            layerGuard = createBinaryOp("<=", rowOneConstant(),
                    wrapRuntimeLimit(ExpressionNode.deepClone(expressionNodePool, limitHi != null ? limitHi : limitLo)));
        }
        scalarCountGuard = scalarCountGuard == null
                ? layerGuard
                : createBinaryOp("and", scalarCountGuard, layerGuard);
    }

    private void addCarrierColumn(IQueryModel model, CharSequence alias, ExpressionNode ast) throws SqlException {
        QueryColumn column = queryColumnPool.next().of(alias, ast, false);
        column.setGenerated(true);
        model.addBottomUpColumn(column);
    }

    private void addColumnToOuterRefSelect(CharSequence outerRefAlias, IQueryModel outerRefSubquery, ExpressionNode outerCol) {
        final CharSequence colName = unqualify(outerCol.token);
        final CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
        characterStoreEntry.put(outerRefAlias).put('_').put(colName);
        final CharSequence baseAlias = characterStoreEntry.toImmutable();
        final CharSequence alias = createColumnAlias(baseAlias, outerRefSubquery);
        if (alias != baseAlias) {
            assert Chars.startsWith(alias, outerRefAlias)
                    && alias.length() > outerRefAlias.length() + 1
                    && alias.charAt(outerRefAlias.length()) == '_';
            outerColSuffix.put(outerCol.token, alias.subSequence(outerRefAlias.length() + 1, alias.length()));
        }
        ExpressionNode ref = expressionNodePool.next().of(
                ExpressionNode.LITERAL, outerCol.token, 0, outerCol.position
        );
        QueryColumn qc = queryColumnPool.next().of(alias, ref);
        qc.setGenerated(true);
        outerToInnerAlias.put(outerCol.token, alias);
        outerRefSubquery.addBottomUpColumnIfNotExists(qc);
    }

    // Builds the boolean predicate equating targetCols with prefixTag. Every FULL JOIN collapses
    // its two branch tag tuples into native coalesced tag columns on the JOIN_FULL_OUTER model, so
    // prefixTag always holds a single branch of plain column literals and hash join keys stay intact.
    private ExpressionNode alignToTaggedPrefix(ObjList<ExpressionNode> targetCols, TaggedPrefix prefixTag) {
        if (prefixTag.isEmpty()) {
            return null;
        }
        return equateColumnTuples(targetCols, prefixTag.singleBranchCols());
    }

    private ExpressionNode equateColumnTuples(ObjList<ExpressionNode> left, ObjList<ExpressionNode> right) {
        assert left.size() == right.size();
        ExpressionNode criteria = null;
        for (int t = 0, n = left.size(); t < n; t++) {
            final ExpressionNode eq = createBinaryOp(
                    "=",
                    ExpressionNode.deepClone(expressionNodePool, left.getQuick(t)),
                    ExpressionNode.deepClone(expressionNodePool, right.getQuick(t))
            );
            criteria = criteria == null ? eq : createBinaryOp("and", criteria, eq);
        }
        return criteria;
    }

    // Adds the outer-ref columns of a copy of the outer-ref join to the projection of a sub-query of
    // wrapWithOuterRefCopy(). A wildcard over the sub-query leaves them out, as a wildcard over the
    // lateral body leaves out its outer-ref columns.
    private void addCopyColumns(
            IQueryModel projection,
            CharSequence copyAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) throws SqlException {
        final ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            if (key != null) {
                final CharSequence columnName = cloneColumnName(copyAlias, key);
                final CharacterStoreEntry ref = characterStore.newEntry();
                ref.put(copyAlias).put('.').put(columnName);
                final QueryColumn column = queryColumnPool.next().of(
                        columnName, expressionNodePool.next().of(ExpressionNode.LITERAL, ref.toImmutable(), 0, 0), false
                );
                column.setGenerated(true);
                projection.addBottomUpColumn(column);
            }
        }
    }

    private CharSequence addCountMarker(int originLayer, CharSequence originAlias, int position) throws SqlException {
        characterStore.newEntry();
        characterStore.put(LATERAL_COUNT_MARKER_PREFIX).put(carrierId++);
        CharSequence markerAlias = SqlUtil.createColumnAlias(
                characterStore,
                characterStore.toImmutable(),
                -1,
                carrierAliases,
                carrierAliasSequenceMap,
                false
        );
        carrierAliases.add(markerAlias);
        addCarrierColumn(carrierChain.getQuick(originLayer - 1), markerAlias, expressionNodePool.next().of(
                ExpressionNode.LITERAL, originAlias, 0, position
        ));
        for (int li = originLayer - 2; li >= 0; li--) {
            addCarrierColumn(carrierChain.getQuick(li), markerAlias, expressionNodePool.next().of(
                    ExpressionNode.LITERAL, markerAlias, 0, position
            ));
        }
        return markerAlias;
    }

    private void addGroupByKeyIfExplicit(IQueryModel keyLayer, ExpressionNode colNode) {
        assert !keyLayer.hasGroupingSets()
                && (keyLayer.getNestedModel() == null || !keyLayer.getNestedModel().hasGroupingSets());
        ObjList<ExpressionNode> groupBy = keyLayer.getGroupBy();
        if (groupBy.size() == 0 && keyLayer.getNestedModel() != null) {
            groupBy = keyLayer.getNestedModel().getGroupBy();
        }
        if (groupBy.size() == 0) {
            return;
        }
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            if (ExpressionNode.compareNodesExact(groupBy.getQuick(i), colNode)) {
                return;
            }
        }
        groupBy.add(ExpressionNode.deepClone(expressionNodePool, colNode));
    }

    private void addGroupingColsToEmbeddedWindows(ExpressionNode node, CharSequence outerRefAlias) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.windowExpression != null) {
                addGroupingColsToPartitionBy(node.windowExpression.getPartitionBy(), outerRefAlias);
            }
            if (node.rhs != null) {
                sqlNodeStack.push(node.rhs);
            }
            for (int i = 0, n = node.args.size(); i < n; i++) {
                sqlNodeStack.push(node.args.getQuick(i));
            }
            node = node.lhs != null ? node.lhs : (sqlNodeStack.poll());
        }
    }

    private void addGroupingColsToPartitionBy(ObjList<ExpressionNode> partitionBy, CharSequence outerRefAlias) {
        for (int j = 0, m = groupingCols.size(); j < m; j++) {
            ExpressionNode gcol = groupingCols.getQuick(j);
            boolean isFound = false;
            for (int k = 0, p = partitionBy.size(); k < p; k++) {
                if (ExpressionNode.compareNodesExact(partitionBy.getQuick(k), gcol)) {
                    isFound = true;
                    break;
                }
            }
            if (!isFound) {
                ExpressionNode cloned = ExpressionNode.deepClone(expressionNodePool, gcol);
                if (outerRefAlias != null) {
                    CharacterStoreEntry cse = characterStore.newEntry();
                    cse.put(outerRefAlias).put('.').put(gcol.token);
                    cloned.token = cse.toImmutable();
                }
                partitionBy.add(cloned);
            }
        }
    }

    private void addSelfCountTemplate(CharSequence alias, int position) {
        ExpressionNode coalesce = expressionNodePool.next().of(
                ExpressionNode.FUNCTION, "coalesce", 0, position
        );
        coalesce.paramCount = 2;
        coalesce.lhs = expressionNodePool.next().of(
                ExpressionNode.LITERAL, alias, 0, position
        );
        coalesce.rhs = expressionNodePool.next().of(
                ExpressionNode.CONSTANT, "0", 0, position
        );
        templateBuffer.add(queryColumnPool.next().of(alias, coalesce));
    }

    // Projects the driver's outer-ref columns under the branch's outerToInnerAlias names,
    // marked generated and included in internal wildcards so enclosing SELECT * layers inside
    // the lateral body pass them through while decorrelate() excludes them from outer wildcards.
    private void addSetOpKeyColumns(
            IQueryModel projection,
            CharSequence driverAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) throws SqlException {
        final ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            final CharSequence targetAlias = outerToInnerAlias.get(key);
            final CharSequence driverColName = cloneColumnName(driverAlias, key);
            final QueryColumn column = queryColumnPool.next().of(
                    targetAlias,
                    expressionNodePool.next().of(ExpressionNode.LITERAL, qualifyWithAlias(driverAlias, driverColName), 0, 0),
                    true
            );
            column.setGenerated(true);
            projection.addBottomUpColumn(column);
        }
    }

    private boolean allLiteralsAreCorrelated(ExpressionNode node, int depth) {
        sqlNodeStack.clear();
        ExpressionNode current = node;
        while (current != null) {
            if (current.type == ExpressionNode.LITERAL) {
                if (current.lateralDepth != depth) {
                    return false;
                }
            } else {
                if (current.rhs != null) {
                    sqlNodeStack.push(current.rhs);
                }
                for (int i = 0, n = current.args.size(); i < n; i++) {
                    sqlNodeStack.push(current.args.getQuick(i));
                }
                if (current.lhs != null) {
                    sqlNodeStack.push(current.lhs);
                }
            }
            current = sqlNodeStack.poll();
        }
        return true;
    }

    private boolean allLiteralsBelongTo(
            ExpressionNode node,
            CharSequence alias,
            IQueryModel outerRefBase
    ) {
        sqlNodeStack.clear();
        ExpressionNode current = node;
        while (current != null) {
            if (current.type == ExpressionNode.LITERAL) {
                int dot = Chars.indexOf(current.token, '.');
                if (dot > 0) {
                    if (!Chars.startsWith(current.token, alias) || dot != alias.length()) {
                        return false;
                    }
                } else if (!canResolveColumnForOuter(current.token, outerRefBase)) {
                    return false;
                }
            } else {
                if (current.rhs != null) {
                    sqlNodeStack.push(current.rhs);
                }
                for (int i = 0, n = current.args.size(); i < n; i++) {
                    sqlNodeStack.push(current.args.getQuick(i));
                }
                if (current.lhs != null) {
                    sqlNodeStack.push(current.lhs);
                }
            }
            current = sqlNodeStack.poll();
        }
        return true;
    }

    // Returns true if any lateral join was found in the model tree.
    private boolean analyzeCorrelation(IQueryModel model, int lateralDepth) throws SqlException {
        if (!model.isOptimisable()) {
            return false;
        }
        boolean hasLateral = false;
        if (model.getNestedModel() != null) {
            hasLateral = analyzeCorrelation(model.getNestedModel(), lateralDepth);
        }
        if (model.getUnionModel() != null) {
            hasLateral |= analyzeCorrelation(model.getUnionModel(), lateralDepth);
        }

        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            IQueryModel joinModel = model.getJoinModels().getQuick(i);
            if (isLateralJoin(joinModel.getJoinType())) {
                hasLateral = true;
                int newDepth = lateralDepth + 1;
                IQueryModel topInner = joinModel.getNestedModel();
                assert topInner != null;
                collectCorrelatedRefs(topInner, model, i, newDepth);
                rejectCorrelatedGroupingSets(topInner, newDepth);
                analyzeCorrelation(topInner, newDepth);
            } else if (joinModel.getNestedModel() != null) {
                hasLateral |= analyzeCorrelation(joinModel.getNestedModel(), lateralDepth);
            }
        }
        return hasLateral;
    }

    // Removes every filter that rejects part of the count domain and returns them
    // ANDed together, with the count replaced by a placeholder. Called only after
    // the body has been admitted, so each filter found here was proved decidable.
    private ExpressionNode andScalarCountGuard(ExpressionNode lifted) {
        if (lifted == null) {
            return scalarCountGuard;
        }
        return scalarCountGuard == null ? lifted : createBinaryOp("and", scalarCountGuard, lifted);
    }

    // Appends the outer-ref key columns of the current lateral depth onto a correlated set-op
    // projection wrapper, reading each key from its generated column on decorrelatedInner.
    private void appendSetOpProjectedKeys(
            IQueryModel wrapper,
            IQueryModel decorrelatedInner,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) throws SqlException {
        final boolean isIncludeIntoWildcard = !wrapper.isOuterRefWildcardExcluded();
        final ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence colAlias = outerToInnerAlias.get(keys.getQuick(i));
            final ExpressionNode colNode = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, colAlias, 0, 0
            );
            final CharSequence subAlias = ensureGeneratedKeyColumn(decorrelatedInner, colNode, colAlias);
            final QueryColumn col = queryColumnPool.next().of(
                    colAlias,
                    expressionNodePool.next().of(ExpressionNode.LITERAL, subAlias, 0, 0),
                    isIncludeIntoWildcard
            );
            col.setGenerated(true);
            wrapper.addBottomUpColumn(col);
        }
    }

    private boolean bodyProjectsOnlyScalarCount(IQueryModel model) {
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        if (columns.size() != 1) {
            return false;
        }
        final ExpressionNode ast = columns.getQuick(0).getAst();
        if (ast == null) {
            return false;
        }
        return isCountAggregate(ast)
                || (ast.type == ExpressionNode.LITERAL && resolvesToScalarCount(ast.token, model, 0));
    }

    // Gives the binding placeholders in the expression their names, see resolveLiftedColumn(). base is the
    // FROM clause of the model that holds the expression; joinModel, when not null, is the lateral join
    // whose criteria hold it.
    private void bindLiftedRefs(ExpressionNode node, IQueryModel base, IQueryModel joinModel) throws SqlException {
        bindLiftedRefs(node, base, joinModel, null);
    }

    private void bindLiftedRefs(
            ExpressionNode node,
            IQueryModel base,
            IQueryModel joinModel,
            IQueryModel skipQualifiedJoinModel
    ) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final int bindingId = liftBindingId(node.token);
            if (bindingId > -1 && bindingId < liftBindingSources.size()) {
                if (skipQualifiedJoinModel != null) {
                    final int dot = Chars.indexOfLastUnquoted(node.token, '.');
                    final ExpressionNode skipAlias = skipQualifiedJoinModel.getAlias();
                    if (dot > 0 && skipAlias != null && Chars.equalsIgnoreCase(skipAlias.token, node.token, 0, dot)) {
                        return;
                    }
                }
                node.token = resolveLiftedColumn(node, bindingId, base, joinModel);
            }
            return;
        }
        // a sub-query node holds its model apart from these, and reads its own FROM clause
        bindLiftedRefs(node.lhs, base, joinModel, skipQualifiedJoinModel);
        bindLiftedRefs(node.rhs, base, joinModel, skipQualifiedJoinModel);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            bindLiftedRefs(node.args.getQuick(i), base, joinModel, skipQualifiedJoinModel);
        }
        if (node.windowExpression != null) {
            final ObjList<ExpressionNode> partitionBy = node.windowExpression.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                bindLiftedRefs(partitionBy.getQuick(i), base, joinModel, skipQualifiedJoinModel);
            }
            final ObjList<ExpressionNode> winOrderBy = node.windowExpression.getOrderBy();
            for (int i = 0, n = winOrderBy.size(); i < n; i++) {
                bindLiftedRefs(winOrderBy.getQuick(i), base, joinModel, skipQualifiedJoinModel);
            }
        }
    }

    // Returns the name of the column of the branch that joinModel joins under joinAlias that the token
    // reads, or null when it reads none. A token qualified with joinAlias names the column after the
    // dot, and an unqualified token names a column of the branch unless another relation of the join
    // layer has a column of that name.
    private CharSequence branchColumnName(CharSequence token, CharSequence joinAlias, IQueryModel joinLayer, IQueryModel joinModel) {
        final int dot = Chars.indexOf(token, '.');
        if (dot < 0) {
            return isResolvedByOtherRelation(token, joinLayer, joinModel) ? null : token;
        }
        return dot == joinAlias.length() && Chars.startsWithIgnoreCase(token, joinAlias)
                ? token.subSequence(dot + 1, token.length())
                : null;
    }

    private int buildCountTemplates(IQueryModel body, int depth) throws SqlException {
        return buildCountTemplates(body, depth, false);
    }

    private int buildCountTemplates(IQueryModel body, int depth, boolean isStrictAllColumns) throws SqlException {
        hasSkippedCountTemplate = false;
        carrierAliases.clear();
        carrierAliasSequenceMap.clear();
        carrierChain.clear();
        IQueryModel current = body;
        boolean hasAggregateTail = false;
        // A carrier column cannot be threaded through a GROUP BY layer (it would be
        // neither key nor aggregate), so such chains only admit self templates,
        // which reference the body's own output and add no carriers.
        boolean isSelfTemplateOnly = false;
        while (current != null) {
            isSelfTemplateOnly |= current.getGroupBy().size() > 0;
            if (current.getBottomUpColumns().size() > 0) {
                carrierChain.add(current);
                if (hasAggregateFunctions(current)) {
                    hasAggregateTail = true;
                    break;
                }
            }
            current = current.getNestedModel();
        }
        if (!hasAggregateTail) {
            return 0;
        }
        for (int i = 0, n = carrierChain.size(); i < n; i++) {
            IQueryModel layer = carrierChain.getQuick(i);
            if (layer.getNestedModel() != null) {
                boolean hasReservedBareWildcardAliases = false;
                ObjList<QueryColumn> columns = layer.getBottomUpColumns();
                for (int j = 0, m = columns.size(); j < m; j++) {
                    ExpressionNode ast = columns.getQuick(j).getAst();
                    if (ast != null && ast.isWildcard()) {
                        final boolean isBareWildcard = Chars.indexOfLastUnquoted(ast.token, '.') < 0;
                        if (isBareWildcard) {
                            if (hasReservedBareWildcardAliases) {
                                continue;
                            }
                            hasReservedBareWildcardAliases = true;
                        } else if (hasEarlierQualifiedWildcardSource(columns, j, ast)) {
                            continue;
                        }
                        reserveWildcardAliases(ast, layer.getNestedModel());
                    }
                }
            }
            ObjList<CharSequence> aliases = layer.getAliasToColumnMap().keys();
            for (int j = 0, m = aliases.size(); j < m; j++) {
                CharSequence alias = aliases.getQuick(j);
                if (alias != null) {
                    carrierAliases.add(alias);
                }
            }
        }
        ObjList<QueryColumn> columns = carrierChain.getQuick(0).getBottomUpColumns();
        final int outputColumnCount = columns.size();
        boolean hasProcessedWildcardSources = false;
        for (int i = 0; i < outputColumnCount; i++) {
            QueryColumn column = columns.getQuick(i);
            ExpressionNode ast = column.getAst();
            if (column instanceof WindowExpression
                    || ast == null
                    || (!isBareGroupByFunc(ast) && checkForChildWindowFunctions(sqlNodeStack2, ast))) {
                if (isStrictAllColumns) {
                    hasSkippedCountTemplate = true;
                }
                continue;
            }
            if (ast.isWildcard()) {
                if (isSelfTemplateOnly) {
                    if (isStrictAllColumns) {
                        hasSkippedCountTemplate = true;
                    }
                } else if (!hasProcessedWildcardSources) {
                    processWildcardSources(0, depth, isStrictAllColumns);
                    hasProcessedWildcardSources = true;
                }
                continue;
            }
            if (isBareZeroOnEmptyColumn(ast, 0)) {
                addSelfCountTemplate(column.getAlias(), ast.position);
                continue;
            }
            if (isSelfTemplateOnly) {
                if (isStrictAllColumns) {
                    hasSkippedCountTemplate = true;
                }
                continue;
            }
            if (isBareGroupByFunc(ast)) {
                continue;
            }
            if (isStrictAllColumns && isBareNullOnEmptyAggregate(ast, 0)) {
                continue;
            }
            if (isTemplateNodeValid(ast, 0, depth, isStrictAllColumns)) {
                templateNodeBudget = TEMPLATE_NODE_BUDGET;
                ExpressionNode template = buildTemplateNode(ast, 0, depth, true);
                assert template != null;
                templateBuffer.add(queryColumnPool.next().of(column.getAlias(), template));
            } else if (isStrictAllColumns) {
                hasSkippedCountTemplate = true;
            }
        }
        return outputColumnCount;
    }

    // Builds union-find equivalence classes over columns of the data source layer that hold the same
    // value in every row of the layer, so that an equality of column a with an outer column holds
    // exactly when that of column b does: a chain of equalities leads from a to b, each a conjunct of
    // the WHERE clause of the layer or of the ON clause of an INNER join, over columns of one type,
    // which = compares without a conversion. Each of the columns belongs to the first table of the
    // layer or to an INNER or CROSS join, so no join NULL-extends some of them and not the others: a
    // LEFT, ASOF or LT join NULL-extends only its own table, a RIGHT, FULL or SPLICE join all the
    // tables before it, whose columns = then matches as NULL to NULL, and UNNEST none. The conditions
    // of the outer-ref join do not count, as they are the ones that the chain makes redundant.
    private boolean buildLayerEqualityClasses(IQueryModel layer, CharSequence outerRefAlias) {
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            switch (joinModels.getQuick(i).getJoinType()) {
                case IQueryModel.JOIN_INNER, IQueryModel.JOIN_CROSS, IQueryModel.JOIN_UNNEST,
                     IQueryModel.JOIN_LEFT_OUTER, IQueryModel.JOIN_ASOF, IQueryModel.JOIN_LT,
                     IQueryModel.JOIN_RIGHT_OUTER, IQueryModel.JOIN_FULL_OUTER, IQueryModel.JOIN_SPLICE:
                    break;
                default:
                    return false;
            }
        }
        assert equatedColumnIds.size() == 0 && equatedColumnParents.size() == 0;
        unionColumnEqualities(layer, layer.getWhereClause());
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            if (joinModel.getJoinType() == IQueryModel.JOIN_INNER
                    && (joinModel.getAlias() == null
                    || !Chars.equalsIgnoreCase(joinModel.getAlias().token, outerRefAlias))) {
                unionColumnEqualities(layer, joinModel.getJoinCriteria());
            }
        }
        return equatedColumnParents.size() > 0;
    }

    private void buildOuterColsFromCorrelatedColumns(
            IQueryModel lateralJoinModel,
            IQueryModel outerModel,
            ObjList<ExpressionNode> result
    ) {
        ObjList<LowerCaseCharSequenceIntHashMap> corrCols = lateralJoinModel.getCorrelatedColumns();
        for (int j = 0, m = corrCols.size(); j < m; j++) {
            LowerCaseCharSequenceIntHashMap colSet = corrCols.getQuick(j);
            if (colSet == null || colSet.size() == 0) {
                continue;
            }
            IQueryModel outerJm = outerModel.getJoinModels().getQuick(j);
            CharSequence modelName = outerJm.getName();
            ObjList<CharSequence> colNames = colSet.keys();
            for (int k = 0, kn = colNames.size(); k < kn; k++) {
                CharSequence colName = colNames.getQuick(k);
                if (modelName != null) {
                    characterStore.newEntry();
                    characterStore.put(modelName).put('.').put(colName);
                    result.add(expressionNodePool.next().of(
                            ExpressionNode.LITERAL, characterStore.toImmutable(), 0, colSet.get(colName)
                    ));
                } else {
                    result.add(expressionNodePool.next().of(
                            ExpressionNode.LITERAL, colName, 0, colSet.get(colName)
                    ));
                }
            }
        }
    }

    // Wraps a decorrelated scalar-aggregate sub-query sInnerTop in a self-compensated sub-query:
    //
    //   SELECT __qdb_rel__K.*, __qdb_outer_ref__D.<cols>[, 1 AS __qdb_tag_present__M]
    //   FROM <driverCopy>
    //   LEFT OUTER JOIN (<sInnerTop>) __qdb_rel__K
    //     ON __qdb_rel__K.<clone_col> = __qdb_outer_ref__D.<driver_col>
    //   [WHERE <branchGuard> [AND <liftedFilter>]]
    //
    // Materializing coalesce(cnt, 0) on this wrapper keeps compensation strictly below any
    // subsequent RIGHT, FULL or SPLICE join in the enclosing FROM clause, so matched and
    // left-only rows keep 0 while rows that a later outer join NULL-extends preserve NULL.
    // The two-layer wrapper/from shape matches wrapWithOuterRefCopy(), so an outer lateral pass
    // can append its own copy onto from via outerRefCopyWrappers without losing driverCopy's
    // hidden tag columns.
    private IQueryModel buildSelfCompensatedScalarWrapper(
            IQueryModel sInnerTop,
            IQueryModel driverCopy,
            ExpressionNode sInnerAlias,
            ExpressionNode sInnerCriteria,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            boolean isSetOpBranch,
            int templateBase,
            ExpressionNode branchGuard,
            ExpressionNode liftedFilter,
            int depth,
            int modelPosition
    ) throws SqlException {
        excludeGeneratedColumnsFromWildcard(sInnerTop);
        sInnerTop.setOuterRefWildcardExcluded(true);

        final IQueryModel sInnerJoin = queryModelPool.next();
        sInnerJoin.setAlias(sInnerAlias);
        sInnerJoin.addModelAliasIndex(sInnerAlias, 0);
        sInnerJoin.setJoinType(IQueryModel.JOIN_LEFT_OUTER);
        sInnerJoin.setJoinCriteria(sInnerCriteria);
        sInnerJoin.setNestedModel(sInnerTop);
        sInnerJoin.setNestedModelIsSubQuery(true);

        final IQueryModel from = queryModelPool.next();
        from.setNestedModel(driverCopy.getNestedModel());
        from.setNestedModelIsSubQuery(true);
        from.setAlias(driverCopy.getAlias());
        from.addModelAliasIndex(driverCopy.getAlias(), 0);
        from.getJoinModels().add(sInnerJoin);
        registerDataSourceAlias(from, sInnerJoin, 1);

        final IQueryModel wrapper = queryModelPool.next();
        wrapper.setNestedModel(from);
        final CharacterStoreEntry wildcard = characterStore.newEntry();
        wildcard.put(sInnerAlias.token).put(".*");
        wrapper.addBottomUpColumn(queryColumnPool.next().of(
                "*", expressionNodePool.next().of(ExpressionNode.LITERAL, wildcard.toImmutable(), 0, modelPosition)
        ));
        if (isSetOpBranch) {
            addSetOpKeyColumns(wrapper, driverCopy.getAlias().token, outerToInnerAlias);
            scalarSetOpWrappers.add(wrapper);
        } else {
            addCopyColumns(wrapper, driverCopy.getAlias().token, outerToInnerAlias);
            wrapper.setOuterRefWildcardExcluded(true);
        }

        if (templateBuffer.size() > templateBase) {
            rewriteTemplateOuterRefs(templateBuffer, templateBase, tagAliasMap, depth);
            wrapper.setLateralCountCoalesceRequired(true);
            wrapper.setLateralCountCoalesceGuard(branchGuard);
            transferCountTemplates(wrapper, sInnerAlias, templateBase);
        }

        ExpressionNode where = null;
        if (branchGuard != null) {
            where = ExpressionNode.deepClone(expressionNodePool, branchGuard);
        }
        if (liftedFilter != null) {
            where = where == null ? liftedFilter : createBinaryOp("and", where, liftedFilter);
        }
        if (where != null) {
            from.setWhereClause(where);
        }
        return wrapper;
    }

    // In validation mode (isBuilding == false) the traversal is side-effect free apart from
    // hasZeroOnEmptyLeaf and returns the input node as a non-null acceptance marker; the
    // build mode reuses the exact same decision points, so it cannot fail after validation.
    private ExpressionNode buildTemplateNode(ExpressionNode node, int layer, int depth, boolean isBuilding) throws SqlException {
        if (--templateNodeBudget < 0) {
            return null;
        }
        if (isBareGroupByFunc(node)) {
            hasAggregateLeaf = true;
            if (isZeroOnEmptyAggregate(node)) {
                hasZeroOnEmptyLeaf = true;
            }
            if (!isBuilding) {
                return node;
            }
            CharSequence carrierAlias = ensureCountCarrier(node);
            ExpressionNode ref = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, carrierAlias, 0, node.position
            );
            if (!isZeroOnEmptyAggregate(node)) {
                return ref;
            }
            ExpressionNode coalesce = expressionNodePool.next().of(
                    ExpressionNode.FUNCTION, "coalesce", 0, node.position
            );
            coalesce.paramCount = 2;
            coalesce.lhs = ref;
            coalesce.rhs = expressionNodePool.next().of(
                    ExpressionNode.CONSTANT, "0", 0, node.position
            );
            return coalesce;
        }
        return switch (node.type) {
            case ExpressionNode.CONSTANT, ExpressionNode.BIND_VARIABLE -> isBuilding
                    ? expressionNodePool.next().of(node.type, node.token, node.precedence, node.position)
                    : node;
            case ExpressionNode.LITERAL -> {
                if (node.lateralDepth == depth) {
                    if (Chars.indexOf(node.token, '.') < 0) {
                        yield null;
                    }
                    yield isBuilding
                            ? expressionNodePool.next().of(ExpressionNode.LITERAL, node.token, node.precedence, node.position)
                            : node;
                }
                if (node.lateralDepth != 0) {
                    yield null;
                }
                for (int li = layer + 1, ln = carrierChain.size(); li < ln; li++) {
                    QueryColumn definition = findOutputColumn(carrierChain.getQuick(li), node.token);
                    if (definition != null && definition.getAst() != null) {
                        if (definition instanceof WindowExpression
                                || checkForChildWindowFunctions(sqlNodeStack2, definition.getAst())) {
                            yield null;
                        }
                        yield buildTemplateNode(definition.getAst(), li, depth, isBuilding);
                    }
                }
                yield null;
            }
            case ExpressionNode.FUNCTION, ExpressionNode.OPERATION -> {
                ExpressionNode target = node;
                if (isBuilding) {
                    target = expressionNodePool.next().of(node.type, node.token, node.precedence, node.position);
                    target.paramCount = node.paramCount;
                }
                if (node.paramCount < 3) {
                    if (node.lhs != null) {
                        ExpressionNode lhs = buildTemplateNode(node.lhs, layer, depth, isBuilding);
                        if (lhs == null) {
                            yield null;
                        }
                        if (isBuilding) {
                            target.lhs = lhs;
                        }
                    }
                    if (node.rhs != null) {
                        ExpressionNode rhs = buildTemplateNode(node.rhs, layer, depth, isBuilding);
                        if (rhs == null) {
                            yield null;
                        }
                        if (isBuilding) {
                            target.rhs = rhs;
                        }
                    }
                } else {
                    for (int i = 0, n = node.args.size(); i < n; i++) {
                        ExpressionNode arg = buildTemplateNode(node.args.getQuick(i), layer, depth, isBuilding);
                        if (arg == null) {
                            yield null;
                        }
                        if (isBuilding) {
                            target.args.add(arg);
                        }
                    }
                }
                yield target;
            }
            default -> null;
        };
    }

    // Returns true if per-side push optimization is possible:
    // - Main chain (nestedModel chain) has no correlated expressions
    // - All branches at terminateHere level are INNER/CROSS/RIGHT
    // - Every branch with correlated ON has a correlated nested model
    //   (so a clone can be pushed into it)
    // Per-side push: skip main chain CROSS JOIN (Neumann-Kemper transform
    // R ⋈ (D ⋈ S) instead of (R × D) ⋈ S). Conditions:
    //  1. Main chain has no own correlated expressions (R doesn't need D)
    //  2. All branches are INNER/CROSS/RIGHT (no LEFT/FULL row preservation), and the slave of
    //     each RIGHT join is a correlated branch: a RIGHT join keeps every row of its slave once
    //     per outer row, which only a slave that joins D does
    //  3. Table-model branches have no correlated ON (can't create clone)
    //  4. At least one correlated branch exists (alignment needs a source)
    //  5. No main chain layer carries a LIMIT. Lateral semantics apply a body
    //     LIMIT per outer row, but per-side push keeps the chain unkeyed, so
    //     the LIMIT would run globally over the decorrelated result, and the
    //     scalar-count guard would never be built (compensateLimit is not
    //     reached for chain layers on this path). The general path partitions
    //     the LIMIT per outer row and guards the count compensation.
    private boolean canPerSidePush(IQueryModel model, int depth) throws SqlException {
        IQueryModel m = model;
        while (m != null) {
            if (m.getUnionModel() != null
                    || m.getLimitLo() != null
                    || m.getLimitHi() != null
                    || m.hasGroupingSets()) {
                return false;
            }
            if (m.isOwnCorrelatedAtDepth(depth, ~CORRELATED_JOIN_ON)) {
                return false;
            }
            IQueryModel nested = m.getNestedModel();
            if (nested == null || !nested.isCorrelatedAtDepth(depth)) {
                final ObjList<IQueryModel> joinModels = m.getJoinModels();
                final int lastNulling = lastMasterNullingJoin(joinModels);
                boolean hasCorrelatedBranch = false;
                boolean hasScalarAggBranch = false;
                for (int i = 1, n = joinModels.size(); i < n; i++) {
                    IQueryModel branch = joinModels.getQuick(i);
                    int jt = branch.getJoinType();
                    if (jt != IQueryModel.JOIN_INNER && jt != IQueryModel.JOIN_CROSS
                            && jt != IQueryModel.JOIN_RIGHT_OUTER) {
                        return false;
                    }
                    boolean hasCorrelatedOn = branch.getJoinCriteria() != null
                            && hasCorrelatedExprAtDepth(branch.getJoinCriteria(), depth);
                    if (hasCorrelatedOn && branch.getNestedModel() == null) {
                        return false;
                    }
                    final boolean isNestedCorrelated = branch.getNestedModel() != null
                            && branch.getNestedModel().isCorrelatedAtDepth(depth);
                    if (jt == IQueryModel.JOIN_RIGHT_OUTER && !isNestedCorrelated) {
                        return false;
                    }
                    if (lastNulling >= i
                            && isNestedCorrelated
                            && scalarAggregateBodyKind(branch.getNestedModel(), false) != SCALAR_BODY_NONE) {
                        hasScalarAggBranch = true;
                    }
                    if (jt == IQueryModel.JOIN_RIGHT_OUTER && hasScalarAggBranch) {
                        return false;
                    }
                    if (hasCorrelatedOn || isNestedCorrelated) {
                        hasCorrelatedBranch = true;
                    }
                }
                return hasCorrelatedBranch;
            }
            m = nested;
        }
        return false;
    }

    private boolean canResolveColumn(CharSequence columnName, IQueryModel jm) {
        if (jm.isFullJoinCoalescedTag(columnName)) {
            return true;
        }
        IQueryModel nested = jm.getNestedModel();
        if (nested != null) {
            if (resolveColumnInChild(columnName, nested)) {
                return true;
            }
        } else if (jm.getTableNameExpr() != null) {
            if (jm.getAliasToColumnNameMap().contains(columnName)) {
                return true;
            }
        }
        return isLocalSelectAlias(columnName, jm);
    }

    private boolean canResolveColumnForOuter(CharSequence columnName, IQueryModel jm) {
        if (jm.getAliasToColumnNameMap().contains(columnName)) {
            return true;
        }
        IQueryModel nested = jm.getNestedModel();
        if (nested != null) {
            return resolveColumnInChild(columnName, nested);
        }
        return false;
    }

    private boolean cannotResolveAliasLocally(CharSequence alias, int end, IQueryModel model) {
        IQueryModel current = model;
        while (current != null) {
            if (current.getModelAliasIndex(alias, 0, end) >= 0) {
                return false;
            }
            if (current.getTableNameExpr() != null
                    || current.getJoinModels().size() > 1
                    || current.isNestedModelIsSubQuery()) {
                break;
            }
            current = current.getNestedModel();
        }
        return true;
    }

    private int classifyGroupByOnZeroCountRow(IQueryModel layer) {
        final ObjList<ExpressionNode> groupBy = layer.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode g = groupBy.getQuick(i);
            if (g == null
                    || g.type != ExpressionNode.LITERAL
                    || !resolvesToScalarCount(g.token, layer, 0)) {
                return ROW_UNPROVABLE;
            }
        }
        return ROW_KEPT;
    }

    private void clearEquatedColumns() {
        if (equatedColumnIds.getKeyCount() > EQUATED_COLUMNS_INITIAL_CAPACITY * 2) {
            equatedColumnIds = new LowerCaseCharSequenceIntHashMap(EQUATED_COLUMNS_INITIAL_CAPACITY);
        } else if (equatedColumnIds.size() > 0) {
            equatedColumnIds.clear();
        }
        if (equatedColumnParents.capacity() > EQUATED_COLUMNS_INITIAL_CAPACITY) {
            equatedColumnParents.restoreInitialCapacity();
        } else {
            equatedColumnParents.clear();
        }
    }

    private CharSequence cloneColumnName(CharSequence cloneAlias, CharSequence outerKey) {
        final CharacterStoreEntry cse = characterStore.newEntry();
        cse.put(cloneAlias).put('_').put(outerColSuffix(outerKey));
        return cse.toImmutable();
    }

    private IQueryModel cloneOuterRef(IQueryModel outerRefJoinModel) {
        return cloneOuterRef(outerRefJoinModel, OUTER_REF_PREFIX, null);
    }

    private IQueryModel cloneOuterRef(
            IQueryModel outerRefJoinModel,
            CharSequence aliasPrefix,
            IQueryModel aliasOwner
    ) {
        CharSequence cloneAlias;
        do {
            characterStore.newEntry();
            characterStore.put(aliasPrefix).put(outerRefId++);
            cloneAlias = characterStore.toImmutable();
        } while (aliasOwner != null && aliasOwner.getModelAliasIndex(cloneAlias, 0, cloneAlias.length()) >= 0);

        // terminateWithTaggedPrefix() can leave the outer-ref join reading its sub-query through a
        // wrapper, which shares the sub-query with a copy ahead of the join
        final IQueryModel origNested = outerRefJoinModel.getNestedModel();
        QueryModel origSubquery = origNested instanceof QueryModelWrapper wrapper ? wrapper.getDelegate() : (QueryModel) origNested;
        // A copy of a copy reads the sub-query that the copy renames. Sharing the renaming layer of
        // the copy would make the code generator build that layer once per wrapper, each time with
        // the wrapper of the sub-query that the layer holds, so that the wrappers of all those
        // layers would read the sub-query through one shared cursor.
        while (outerRefRenamingLayers.contains(origSubquery)) {
            final IQueryModel renamed = origSubquery.getNestedModel().getNestedModel();
            origSubquery = renamed instanceof QueryModelWrapper wrapper ? wrapper.getDelegate() : (QueryModel) renamed;
        }
        IQueryModel sharedDistinct = createSharedRef(origSubquery);
        IQueryModel renamingLayer = queryModelPool.next();
        IQueryModel emptyLayer = queryModelPool.next();
        emptyLayer.setNestedModel(sharedDistinct);
        renamingLayer.setNestedModel(emptyLayer);

        ObjList<QueryColumn> origCols = origSubquery.getBottomUpColumns();
        for (int oc = 0, ocn = origCols.size(); oc < ocn; oc++) {
            QueryColumn origCol = origCols.getQuick(oc);
            CharSequence origAlias = origCol.getAlias();
            int suffixStart = outerRefSuffixStart(origAlias);
            CharacterStoreEntry cse = characterStore.newEntry();
            cse.put(cloneAlias).put('_').put(origAlias, suffixStart, origAlias.length());
            CharSequence newColAlias = cse.toImmutable();
            ExpressionNode ref = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, origAlias, 0, 0
            );
            QueryColumn generatedColumn = queryColumnPool.next().of(newColAlias, ref);
            generatedColumn.setGenerated(true);
            renamingLayer.addBottomUpColumnIfNotExists(generatedColumn);
        }
        outerRefRenamingLayers.add(renamingLayer);

        IQueryModel clonedOuterRef = queryModelPool.next();
        clonedOuterRef.setNestedModel(renamingLayer);
        clonedOuterRef.setNestedModelIsSubQuery(true);
        ExpressionNode cloneAliasExpr = expressionNodePool.next().of(
                ExpressionNode.LITERAL, cloneAlias, 0, 0
        );
        clonedOuterRef.setAlias(cloneAliasExpr);
        // a join model resolves its own alias, as the optimiser reads a filter that it moves there
        clonedOuterRef.addModelAliasIndex(cloneAliasExpr, 0);
        clonedOuterRef.setJoinType(IQueryModel.JOIN_CROSS);
        return clonedOuterRef;
    }

    private ExpressionNode cloneWithCountPlaceholder(ExpressionNode node, IQueryModel layer) {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL && resolvesToScalarCount(node.token, layer, 0)) {
            return expressionNodePool.next().of(
                    ExpressionNode.LITERAL, LATERAL_COUNT_PLACEHOLDER, 0, node.position
            );
        }
        final ExpressionNode copy = expressionNodePool.next().of(
                node.type, node.token, node.precedence, node.position
        );
        copy.paramCount = node.paramCount;
        copy.lhs = cloneWithCountPlaceholder(node.lhs, layer);
        copy.rhs = cloneWithCountPlaceholder(node.rhs, layer);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            copy.args.add(cloneWithCountPlaceholder(node.args.getQuick(i), layer));
        }
        return copy;
    }

    // Collects the outer-ref columns of a copy of the outer-ref join, as the relation under
    // relationAlias provides them: the copy itself, or the sub-query of wrapWithOuterRefCopy() that
    // joins it. One column per outer column in the order of outerToInnerAlias.keys(), named as
    // cloneOuterRef() and saveAndRemapOuterToInnerAlias() name them.
    private void collectCopyTag(
            CharSequence relationAlias,
            CharSequence copyAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            ObjList<ExpressionNode> tag
    ) {
        tag.clear();
        final ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence key = keys.getQuick(i);
            if (key != null) {
                final CharacterStoreEntry entry = characterStore.newEntry();
                entry.put(relationAlias).put('.').put(copyAlias).put('_').put(outerColSuffix(key));
                tag.add(expressionNodePool.next().of(ExpressionNode.LITERAL, entry.toImmutable(), 0, 0));
            }
        }
    }

    private void collectCorrelatedRef(
            ExpressionNode node,
            IQueryModel outerModel,
            int lateralJoinIndex,
            int lateralDepth,
            IQueryModel innerModel,
            ObjList<LowerCaseCharSequenceIntHashMap> correlatedColumns
    ) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (node.isWildcard()) {
                return;
            }
            int dotPos = Chars.indexOf(node.token, '.');
            if (dotPos > 0) {
                int jmIndex = outerModel.getModelAliasIndex(node.token, 0, dotPos);
                if (jmIndex >= 0 && jmIndex < lateralJoinIndex
                        && cannotResolveAliasLocally(node.token, dotPos, innerModel)) {
                    ensureCorrelatedColumnSet(correlatedColumns, jmIndex).put(
                            node.token,
                            node.position,
                            dotPos + 1,
                            node.token.length()
                    );
                    node.lateralDepth = lateralDepth;
                    hasCorrelation = true;
                }
            } else if (!canResolveColumn(node.token, innerModel)) {
                for (int j = 0; j < lateralJoinIndex; j++) {
                    IQueryModel outerJm = outerModel.getJoinModels().getQuick(j);
                    if (canResolveColumnForOuter(node.token, outerJm)) {
                        ensureCorrelatedColumnSet(correlatedColumns, j).put(node.token, node.position);
                        node.lateralDepth = lateralDepth;
                        hasCorrelation = true;
                        break;
                    }
                }
            }
        } else if (node.type == ExpressionNode.QUERY && node.queryModel != null) {
            collectCorrelatedRefs(node.queryModel, outerModel, lateralJoinIndex, lateralDepth, correlatedColumns, false);
        } else {
            collectCorrelatedRef(node.lhs, outerModel, lateralJoinIndex, lateralDepth, innerModel, correlatedColumns);
            collectCorrelatedRef(node.rhs, outerModel, lateralJoinIndex, lateralDepth, innerModel, correlatedColumns);
            for (int i = 0, n = node.args.size(); i < n; i++) {
                collectCorrelatedRef(node.args.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, innerModel, correlatedColumns);
            }
            if (node.windowExpression != null) {
                ObjList<ExpressionNode> partitionBy = node.windowExpression.getPartitionBy();
                for (int i = 0, n = partitionBy.size(); i < n; i++) {
                    collectCorrelatedRef(partitionBy.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, innerModel, correlatedColumns);
                }
                ObjList<ExpressionNode> winOrderBy = node.windowExpression.getOrderBy();
                for (int i = 0, n = winOrderBy.size(); i < n; i++) {
                    collectCorrelatedRef(winOrderBy.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, innerModel, correlatedColumns);
                }
            }
        }
    }

    private void collectCorrelatedRefs(
            IQueryModel topInner,
            IQueryModel outerModel,
            int lateralJoinIndex,
            int lateralDepth
    ) {
        ObjList<LowerCaseCharSequenceIntHashMap> correlatedColumns =
                outerModel.getJoinModels().getQuick(lateralJoinIndex).getCorrelatedColumns();
        collectCorrelatedRefs(topInner, outerModel, lateralJoinIndex, lateralDepth, correlatedColumns, true);
    }

    private void collectCorrelatedRefs(
            IQueryModel model,
            IQueryModel outerModel,
            int lateralJoinIndex,
            int lateralDepth,
            ObjList<LowerCaseCharSequenceIntHashMap> correlatedColumns,
            boolean isTrackingDepth
    ) {
        IQueryModel current = model;
        while (current != null) {
            if (isTrackingDepth) {
                hasCorrelation = false;
            }
            int correlationFlags = scanModelForCorrelatedRefs(current, outerModel, lateralJoinIndex, lateralDepth, correlatedColumns);

            if (isTrackingDepth && correlationFlags != 0) {
                current.makeCorrelatedAtDepth(lateralDepth, correlationFlags);
            }

            for (int i = 1, n = current.getJoinModels().size(); i < n; i++) {
                IQueryModel jm = current.getJoinModels().getQuick(i);
                if (jm.getNestedModel() != null) {
                    collectCorrelatedRefs(jm.getNestedModel(), outerModel, lateralJoinIndex, lateralDepth, correlatedColumns, isTrackingDepth);
                }
            }
            if (current.getUnionModel() != null) {
                collectCorrelatedRefs(current.getUnionModel(), outerModel, lateralJoinIndex, lateralDepth, correlatedColumns, isTrackingDepth);
            }

            current = current.getNestedModel();
        }
    }

    private void collectOuterRefAliases(IQueryModel model, ObjList<ExpressionNode> result) {
        IQueryModel m = model;
        while (m != null && !(m instanceof QueryModelWrapper)) {
            for (int j = 1, n = m.getJoinModels().size(); j < n; j++) {
                IQueryModel jm = m.getJoinModels().getQuick(j);
                if (jm.getAlias() != null
                        && Chars.startsWith(jm.getAlias().token, OUTER_REF_PREFIX)) {
                    result.add(jm.getAlias());
                }
            }
            m = m.getNestedModel();
        }
    }

    // Collects the conjuncts of the criteria of an outer-ref join other than the equalities that
    // give the outer-ref columns their equivalents in outerToInnerAlias. When Pass 3 removes the
    // join, the lateral join enforces only those equalities, by comparing each equivalent with its
    // outer column. It enforces as well an equality of an outer-ref column with another column that
    // the data source layer keeps equal to the equivalent, see isEquatedInLayer().
    private void collectResidualConjuncts(
            ExpressionNode criteria,
            CharSequence outerRefAlias,
            IQueryModel dataSourceLayer,
            ObjList<ExpressionNode> result
    ) {
        splitAndPredicates(criteria, result);
        // 0 = not built yet, 1 = built with equalities, -1 = no usable equalities or unsupported join type
        int equalityState = 0;
        int writeIdx = 0;
        final int n = result.size();
        for (int i = 0; i < n; i++) {
            final ExpressionNode conjunct = result.getQuick(i);
            final ExpressionNode outerRef = findMappedOuterRefOperand(conjunct, outerRefAlias);
            boolean isRedundant = false;
            if (outerRef != null) {
                final ExpressionNode equivalent = outerRef == conjunct.lhs ? conjunct.rhs : conjunct.lhs;
                final CharSequence mapped = outerToInnerAlias.get(outerRef.token);
                // scanWhereForOuterRefEqualities() already mapped every outerRef in criteria
                assert mapped != null;
                if (Chars.equalsIgnoreCase(mapped, equivalent.token)) {
                    isRedundant = true;
                } else {
                    if (equalityState == 0) {
                        equalityState = buildLayerEqualityClasses(dataSourceLayer, outerRefAlias) ? 1 : -1;
                    }
                    if (equalityState > 0 && isEquatedInLayer(equivalent.token, mapped)) {
                        isRedundant = true;
                    }
                }
            }
            if (!isRedundant) {
                if (writeIdx != i) {
                    result.setQuick(writeIdx, conjunct);
                }
                writeIdx++;
            }
        }
        for (int i = writeIdx; i < n; i++) {
            result.setQuick(i, null);
        }
        result.setPos(writeIdx);
        if (equalityState > 0) {
            clearEquatedColumns();
        }
    }

    // Adds groupingCols (outer ref columns) to GROUP BY and SELECT.
    // Without this, the aggregate collapses all outer-ref groups into one row.
    //   Before: SELECT count(*) FROM trades WHERE order_id = __outer_ref__.id
    //   After:  SELECT __outer_ref__.id, count(*) FROM trades ... GROUP BY __outer_ref__.id
    private void compensateAggregate(IQueryModel inner) throws SqlException {
        ObjList<ExpressionNode> groupBy = inner.getGroupBy();
        // analyzeCorrelation() rejects a grouping sets query correlated at or below this
        // layer through rejectCorrelatedGroupingSets(), so no grouping key is compensated here.
        assert !(groupBy.size() > 0 && inner.hasGroupingSets() && groupingCols.size() > 0);
        if (groupBy != null && groupBy.size() > 0) {
            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                ExpressionNode col = groupingCols.getQuick(i);
                boolean isFound = false;
                for (int j = 0, m = groupBy.size(); j < m; j++) {
                    if (ExpressionNode.compareNodesExact(groupBy.getQuick(j), col)) {
                        isFound = true;
                        break;
                    }
                }
                if (!isFound) {
                    inner.addGroupBy(ExpressionNode.deepClone(expressionNodePool, col));
                }
            }

            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                ExpressionNode col = groupingCols.getQuick(i);
                ensureColumnInSelect(inner, col, col.token);
            }
        }
    }

    // Adds groupingCols to SELECT so DISTINCT preserves per-outer-row identity.
    // GROUP BY is not needed — DISTINCT already deduplicates across all columns.
    //   Before: SELECT DISTINCT category FROM trades WHERE order_id = __outer_ref__.id
    //   After:  SELECT DISTINCT category, __outer_ref__.id FROM trades ...
    private void compensateDistinct(IQueryModel inner) throws SqlException {
        for (int j = 0, m = groupingCols.size(); j < m; j++) {
            ExpressionNode col = groupingCols.getQuick(j);
            ensureColumnInSelect(inner, col, col.token);
        }
    }

    // Compensates LATEST BY inside a lateral subquery to ensure per-outer-row computation.
    //
    // LATEST BY operates at the physical table scan level, BEFORE the WHERE filter.
    // But original LATERAL semantics require WHERE FIRST, then LATEST BY.
    // This difference is safe only when ALL correlations are equalities.
    //
    // Fast path — add inner physical column to PARTITION BY (native LATEST BY preserved):
    //   Condition: ALL correlations are equalities (no non-eq correlation at all).
    //             Each groupingCol maps to an inner physical column via WHERE equality.
    //   Example:
    //     SELECT * FROM orders o JOIN LATERAL (
    //         SELECT category, qty FROM trades
    //         WHERE order_id = o.id
    //         LATEST ON ts PARTITION BY category
    //     ) t
    //   After compensation:
    //     LATEST ON ts PARTITION BY category, order_id
    //   This is safe because LATEST BY groups by order_id (physical column),
    //   and the equality WHERE becomes a hash join — execution order doesn't matter.
    //
    // Fallback — convert to row_number() OVER (...) = 1 (window function replacement):
    //   Condition: ANY non-equality correlation exists (e.g., ts > o.start_ts, price > o.min_price).
    //   Why: LATEST BY runs before WHERE at table scan level. If non-eq WHERE filters
    //        affect which row is "latest", the semantics change. Example:
    //          trades: (cat=A, price=50, ts=00:20), (cat=A, price=100, ts=00:10)
    //          WHERE price > 60 LATEST ON ts PARTITION BY category
    //        LATERAL: WHERE first → {price=100} → latest = price=100 ✓
    //        Fast path: LATEST first → price=50 (highest ts) → WHERE price>60 → filtered out ✗
    //   Example:
    //     WHERE order_id = o.id AND ts > o.start_ts   ← has non-eq → fallback
    //   After conversion:
    //     filterModel (WHERE _latest_rn = 1)
    //       → windowLayer (row_number() OVER (PARTITION BY category, groupingCols
    //                       ORDER BY ts DESC) AS _latest_rn)
    //         → trades CROSS JOIN __qdb_outer_ref__0
    //           WHERE order_id = __qdb_outer_ref__0_id AND ts > __qdb_outer_ref__0_start_ts
    private IQueryModel compensateLatestBy(
            IQueryModel inner,
            IQueryModel parent,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) throws SqlException {
        ObjList<ExpressionNode> latestBy = inner.getLatestBy();

        boolean isNativeLatestByUsable = !hasNonEqualityCorrelation(inner.getWhereClause(), depth)
                && groupingCols.size() > 0;

        if (isNativeLatestByUsable) {
            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                CharSequence outerRefAlias = groupingCols.getQuick(i).token;
                CharSequence innerCol = findInnerPhysicalColumn(inner.getWhereClause(), outerRefAlias, outerToInnerAlias);
                if (innerCol == null) {
                    isNativeLatestByUsable = false;
                    break;
                }
            }
        }

        if (isNativeLatestByUsable) {
            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                CharSequence outerRefAlias = groupingCols.getQuick(i).token;
                CharSequence innerCol = findInnerPhysicalColumn(inner.getWhereClause(), outerRefAlias, outerToInnerAlias);
                boolean isFound = false;
                for (int j = 0, m = latestBy.size(); j < m; j++) {
                    if (Chars.equalsIgnoreCase(latestBy.getQuick(j).token, innerCol)) {
                        isFound = true;
                        break;
                    }
                }
                if (!isFound) {
                    latestBy.add(expressionNodePool.next().of(
                            ExpressionNode.LITERAL, innerCol, 0, 0
                    ));
                }
                ensureColumnInSelect(inner, groupingCols.getQuick(i), groupingCols.getQuick(i).token);
            }
            return inner;
        }

        // Fallback: convert LATEST BY to row_number() OVER (...) = 1
        return convertLatestByToWindowFunction(inner, parent, outerToInnerAlias, depth);
    }

    // Converts LIMIT N to row_number() OVER (PARTITION BY groupingCols ORDER BY ...) <= N.
    // A plain LIMIT applies globally after decorrelation, but lateral semantics require
    // per-outer-row limiting.
    //   Before: SELECT * FROM trades WHERE order_id = __outer_ref__.id ORDER BY ts LIMIT 3
    //   After:  SELECT * FROM (
    //             SELECT *, row_number() OVER (PARTITION BY __outer_ref__.id ORDER BY ts) AS __lateral_rn
    //             FROM trades ...
    //           ) WHERE __lateral_rn <= 3
    private IQueryModel compensateLimit(
            IQueryModel current,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) throws SqlException {
        final IQueryModel originalCurrent = current;
        ExpressionNode limitHi = current.getLimitHi();
        ExpressionNode limitLo = current.getLimitLo();
        if (limitHi == null && limitLo == null) {
            return current;
        }

        // compensateLimit turns LIMIT into `__lateral_rn <= limit`, which is a
        // contradiction for a negative limit. QuestDB's negative-limit semantics
        // (last |N| rows) cannot be expressed by that filter, so reject instead of
        // silently emptying the body.
        rejectNegativeLateralLimit(limitLo);
        rejectNegativeLateralLimit(limitHi);

        // Captured before rewriteOuterRefs turns outer refs into body-local aliases.
        // It must be a deep copy: rewriteOuterRefs rewrites operator nodes IN PLACE, so
        // holding the reference alone would hand the guard a rewritten alias.
        final ExpressionNode originalLimitLo = limitLo == null
                ? null : ExpressionNode.deepClone(expressionNodePool, limitLo);
        final ExpressionNode originalLimitHi = limitHi == null
                ? null : ExpressionNode.deepClone(expressionNodePool, limitHi);

        if (limitHi != null && hasCorrelatedExprAtDepth(limitHi, depth)) {
            limitHi = rewriteOuterRefs(limitHi, outerToInnerAlias, depth);
        }
        if (limitLo != null && hasCorrelatedExprAtDepth(limitLo, depth)) {
            limitLo = rewriteOuterRefs(limitLo, outerToInnerAlias, depth);
        }
        limitLo = wrapRuntimeLimit(limitLo);
        limitHi = wrapRuntimeLimit(limitHi);

        orderBySave.clear();
        orderByDirSave.clear();
        IQueryModel orderByModel = null;
        IQueryModel cur = current;
        while (cur != null) {
            if (cur.getOrderBy().size() > 0) {
                orderByModel = cur;
                for (int i = 0, n = cur.getOrderBy().size(); i < n; i++) {
                    orderBySave.add(cur.getOrderBy().getQuick(i));
                    orderByDirSave.add(cur.getOrderByDirection().getQuick(i));
                }
                break;
            }
            if (cur.getTableNameExpr() != null || cur.getJoinModels().size() > 1) {
                break;
            }
            cur = cur.getNestedModel();
        }

        CharSequence rnAlias = createColumnAlias("__lateral_rn", current);
        ExpressionNode rnFunc = expressionNodePool.next().of(
                ExpressionNode.FUNCTION, "row_number", 0, 0
        );
        rnFunc.paramCount = 0;

        WindowExpression rnWindowExpr = windowExpressionPool.next();
        rnWindowExpr.of(rnAlias, rnFunc);
        // the filter above reads the row number by its name, and a wildcard of the body must not
        // return it
        rnWindowExpr.setIncludeIntoWildcard(false);

        for (int i = 0, n = orderBySave.size(); i < n; i++) {
            rnWindowExpr.getOrderBy().add(
                    ExpressionNode.deepClone(expressionNodePool, orderBySave.getQuick(i)));
            rnWindowExpr.getOrderByDirection().add(orderByDirSave.getQuick(i));
        }

        boolean isWrappingNeeded = current.getGroupBy().size() > 0
                || (current.getNestedModel() != null && current.getNestedModel().getGroupBy().size() > 0)
                || hasAggregateFunctions(current)
                || current.isDistinct();
        IQueryModel windowLayer = null;
        if (isWrappingNeeded) {
            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                rnWindowExpr.getPartitionBy().add(
                        ExpressionNode.deepClone(expressionNodePool, groupingCols.getQuick(i)));
            }

            IQueryModel flatWrapper = queryModelPool.next();
            flatWrapper.setNestedModel(current);
            flatWrapper.setNestedModelIsSubQuery(true);

            windowLayer = queryModelPool.next();
            windowLayer.setNestedModel(flatWrapper);
            windowLayer.setNestedModelIsSubQuery(true);

            ObjList<QueryColumn> curCols = current.getBottomUpColumns();
            for (int i = 0, n = curCols.size(); i < n; i++) {
                copyColumn(windowLayer, curCols.getQuick(i));
            }
            for (int i = 0, n = groupingCols.size(); i < n; i++) {
                ExpressionNode gcol = groupingCols.getQuick(i);
                ExpressionNode ref = ExpressionNode.deepClone(expressionNodePool, gcol);
                CharSequence alias = createColumnAlias(gcol.token, windowLayer);
                QueryColumn groupingColumn = queryColumnPool.next().of(alias, ref);
                groupingColumn.setGenerated(true);
                windowLayer.addBottomUpColumn(groupingColumn);
            }
            windowLayer.addBottomUpColumn(rnWindowExpr);
        } else {
            current.addBottomUpColumn(rnWindowExpr);
        }

        current.setLimit(null, null);
        if (orderByModel != null) {
            orderByModel.getOrderBy().clear();
            orderByModel.getOrderByDirection().clear();
        }
        current.getOrderBy().clear();
        current.getOrderByDirection().clear();

        if (isWrappingNeeded) {
            current = windowLayer;
        }

        ExpressionNode rnRef = expressionNodePool.next().of(
                ExpressionNode.LITERAL, rnAlias, 0, 0
        );

        ExpressionNode rnFilter;
        if (limitHi != null && limitLo != null) {
            ExpressionNode upperBound = createBinaryOp("<=", rnRef, limitHi);
            ExpressionNode lowerBound = createBinaryOp(">",
                    ExpressionNode.deepClone(expressionNodePool, rnRef), limitLo);
            rnFilter = createBinaryOp("and", lowerBound, upperBound);
        } else {
            rnFilter = createBinaryOp("<=", rnRef, limitHi != null ? limitHi : limitLo);
        }

        // A scalar-count body emits exactly one row per group, so __lateral_rn is
        // always 1 there. Evaluating this very filter at row 1 therefore answers
        // "did the LIMIT keep the aggregate row?", which is exactly the condition
        // under which coalesce(count, 0) may be applied. Deriving the guard from the
        // filter itself means the two can never disagree, for any LIMIT form.
        accumulateScalarCountGuard(
                originalLimitLo,
                originalLimitHi,
                hasColumnRef(originalLimitLo) || hasColumnRef(originalLimitHi)
        );

        IQueryModel filterModel = queryModelPool.next();
        filterModel.setNestedModel(current);
        filterModel.setNestedModelIsSubQuery(true);
        filterModel.setWhereClause(rnFilter);

        IQueryModel outerSelect = queryModelPool.next();
        outerSelect.setNestedModel(filterModel);
        outerSelect.setNestedModelIsSubQuery(true);
        copyColumnsExcept(current, outerSelect, rnAlias);

        IQueryModel result = replaceAndTransferDependents(originalCurrent, outerSelect);
        // count templates resolve by join alias, which is visible only in the wrapped model's scope
        if (outerSelect.isLateralCountCoalesceRequired()) {
            originalCurrent.setLateralCountCoalesceRequired(true);
            originalCurrent.setLateralCountCoalesceGuard(outerSelect.getLateralCountCoalesceGuard());
            ObjList<QueryColumn> lateralCountTemplates = outerSelect.getLateralCountTemplates();
            for (int i = 0, n = lateralCountTemplates.size(); i < n; i++) {
                originalCurrent.addLateralCountTemplate(lateralCountTemplates.getQuick(i));
            }
            lateralCountTemplates.clear();
            outerSelect.setLateralCountCoalesceRequired(false);
            outerSelect.setLateralCountCoalesceGuard(null);
        }
        return result;
    }

    // Adds groupingCols to SELECT so SAMPLE BY results are partitioned per outer row.
    // SAMPLE BY already acts as an implicit GROUP BY on the time bucket, so we only
    // need the outer ref column visible in SELECT for the alignment join.
    //   Before: SELECT ts, count(*) FROM trades WHERE ... SAMPLE BY 1h
    //   After:  SELECT ts, count(*), __outer_ref__.id FROM trades WHERE ... SAMPLE BY 1h
    private void compensateSampleBy(IQueryModel inner) throws SqlException {
        for (int i = 0, n = groupingCols.size(); i < n; i++) {
            ExpressionNode col = groupingCols.getQuick(i);
            ensureColumnInSelect(inner, col, col.token);
        }
    }

    // Adds groupingCols to every window function's PARTITION BY so the window
    // computes per outer row instead of across all rows globally.
    //   Before: SELECT qty, sum(qty) OVER (ORDER BY ts) FROM trades WHERE ...
    //   After:  SELECT qty, sum(qty) OVER (PARTITION BY __outer_ref__.id ORDER BY ts)
    //           , __outer_ref__.id FROM trades ...
    private void compensateWindow(IQueryModel inner, CharSequence outerRefAlias) throws SqlException {
        for (int i = 0, n = inner.getBottomUpColumns().size(); i < n; i++) {
            QueryColumn col = inner.getBottomUpColumns().getQuick(i);
            if (col instanceof WindowExpression we) {
                addGroupingColsToPartitionBy(we.getPartitionBy(), outerRefAlias);
            } else {
                addGroupingColsToEmbeddedWindows(col.getAst(), outerRefAlias);
            }
        }
        for (int j = 0, m = groupingCols.size(); j < m; j++) {
            ExpressionNode gcol = groupingCols.getQuick(j);
            ensureColumnInSelect(inner, gcol, gcol.token);
        }
    }

    private ExpressionNode conjoin(ObjList<ExpressionNode> predicates) {
        if (predicates.size() == 0) {
            return null;
        }
        ExpressionNode result = predicates.getQuick(0);
        for (int i = 1, n = predicates.size(); i < n; i++) {
            result = createBinaryOp("and", result, predicates.getQuick(i));
        }
        return result;
    }

    private boolean constantTruth(boolean holds) {
        if (holds) {
            truthLo = Long.MIN_VALUE;
            truthHi = Long.MAX_VALUE;
        } else {
            // empty interval
            truthLo = Long.MAX_VALUE;
            truthHi = Long.MIN_VALUE;
        }
        return true;
    }

    private IQueryModel convertLatestByToWindowFunction(
            final IQueryModel inner,
            IQueryModel parent,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) throws SqlException {
        ObjList<ExpressionNode> latestBy = inner.getLatestBy();
        CharSequence rnAlias = createColumnAlias("_latest_rn", inner);
        ExpressionNode rnFunc = expressionNodePool.next().of(
                ExpressionNode.FUNCTION, "row_number", 0, 0
        );
        rnFunc.paramCount = 0;

        WindowExpression rnWindowExpr = windowExpressionPool.next();
        rnWindowExpr.of(rnAlias, rnFunc);

        for (int i = 0, n = latestBy.size(); i < n; i++) {
            ExpressionNode cloned = latestBy.getQuick(i);
            if (hasCorrelatedExprAtDepth(cloned, depth)) {
                cloned = rewriteOuterRefs(cloned, outerToInnerAlias, depth);
            }
            rnWindowExpr.getPartitionBy().add(cloned);
        }
        for (int i = 0, n = groupingCols.size(); i < n; i++) {
            rnWindowExpr.getPartitionBy().add(
                    ExpressionNode.deepClone(expressionNodePool, groupingCols.getQuick(i)));
        }

        ExpressionNode tsExpr = inner.getTimestamp();
        if (tsExpr != null) {
            rnWindowExpr.getOrderBy().add(
                    ExpressionNode.deepClone(expressionNodePool, tsExpr));
            rnWindowExpr.getOrderByDirection().add(IQueryModel.ORDER_DIRECTION_DESCENDING);
        }

        latestBy.clear();

        IQueryModel windowLayer = queryModelPool.next();
        windowLayer.setNestedModel(inner);
        if (parent != null && parent.getBottomUpColumns().size() > 0) {
            ObjList<QueryColumn> parentCols = parent.getBottomUpColumns();
            for (int i = 0, n = parentCols.size(); i < n; i++) {
                copyColumn(windowLayer, parentCols.getQuick(i));
            }
        }
        for (int i = 0, n = groupingCols.size(); i < n; i++) {
            ExpressionNode gcol = groupingCols.getQuick(i);
            ensureColumnInSelect(windowLayer, gcol, gcol.token);
        }
        windowLayer.addBottomUpColumn(rnWindowExpr);
        ExpressionNode rnRef = expressionNodePool.next().of(
                ExpressionNode.LITERAL, rnAlias, 0, 0
        );
        ExpressionNode one = expressionNodePool.next().of(
                ExpressionNode.CONSTANT, "1", 0, 0
        );

        IQueryModel filterModel = queryModelPool.next();
        filterModel.setNestedModel(windowLayer);
        filterModel.setNestedModelIsSubQuery(true);
        filterModel.setWhereClause(createBinaryOp("=", rnRef, one));
        return replaceAndTransferDependents(inner, filterModel);
    }

    private void copyColumn(IQueryModel target, QueryColumn column) throws SqlException {
        ExpressionNode ref = expressionNodePool.next().of(
                ExpressionNode.LITERAL, column.getAlias(), 0, 0
        );
        QueryColumn wrapperColumn = queryColumnPool.next().of(
                column.getAlias(), ref, column.isIncludeIntoWildcard()
        );
        wrapperColumn.setGenerated(column.isGenerated());
        target.addBottomUpColumn(wrapperColumn);
    }

    private void copyColumnsExcept(
            IQueryModel source,
            IQueryModel target,
            CharSequence excludeAlias
    ) throws SqlException {
        ObjList<QueryColumn> cols = source.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn col = cols.getQuick(i);
            if (!Chars.equalsIgnoreCase(col.getAlias(), excludeAlias)) {
                copyColumn(target, col);
            }
        }
    }

    private boolean countIntervalFor(int op, long k) {
        switch (op) {
            case CMP_EQ -> {
                truthLo = k;
                truthHi = k;
                return true;
            }
            case CMP_NE -> {
                // the complement of a point is two intervals; only a negative k,
                // which no count can equal, collapses back to the whole domain
                if (k >= 0) {
                    return false;
                }
                truthLo = Long.MIN_VALUE;
                truthHi = Long.MAX_VALUE;
                return true;
            }
            case CMP_LT -> {
                if (k == Long.MIN_VALUE) {
                    return constantTruth(false);
                }
                truthLo = Long.MIN_VALUE;
                truthHi = k - 1;
                return true;
            }
            case CMP_LE -> {
                truthLo = Long.MIN_VALUE;
                truthHi = k;
                return true;
            }
            case CMP_GT -> {
                if (k == Long.MAX_VALUE) {
                    return constantTruth(false);
                }
                truthLo = k + 1;
                truthHi = Long.MAX_VALUE;
                return true;
            }
            default -> {
                truthLo = k;
                truthHi = Long.MAX_VALUE;
                return true;
            }
        }
    }

    private ExpressionNode createBinaryOp(CharSequence op, ExpressionNode lhs, ExpressionNode rhs) {
        ExpressionNode node = expressionNodePool.next().of(
                ExpressionNode.OPERATION, op, 0, lhs != null ? lhs.position : 0
        );
        node.paramCount = 2;
        node.lhs = lhs;
        node.rhs = rhs;
        return node;
    }

    private CharSequence createColumnAlias(CharSequence name, IQueryModel model) {
        return SqlUtil.createColumnAlias(
                characterStore,
                name,
                Chars.indexOfLastUnquoted(name, '.'),
                model.getAliasToColumnMap(),
                model.getAliasSequenceMap(),
                false
        );
    }

    private IQueryModel createOuterRefBase(IQueryModel outerJm) throws SqlException {
        IQueryModel outerRefBase = queryModelPool.next();
        if (outerJm.getTableNameExpr() != null) {
            outerRefBase.setTableNameExpr(
                    ExpressionNode.deepClone(expressionNodePool, outerJm.getTableNameExpr())
            );
        } else if (outerJm.getNestedModel() != null) {
            IQueryModel iNestModel = outerJm.getNestedModel();
            QueryModel nestModel = iNestModel instanceof QueryModelWrapper ? ((QueryModelWrapper) iNestModel).getDelegate() : (QueryModel) iNestModel;
            QueryModelWrapper wrapper = queryModelWrapperPool.next();
            nestModel.getSharedRefs().add(wrapper);
            wrapper.of(nestModel, nestModel.getSharedRefs().size());
            outerRefBase.setNestedModel(wrapper);
            outerRefBase.setNestedModelIsSubQuery(outerJm.isNestedModelIsSubQuery());
        } else {
            throw SqlException.position(outerJm.getModelPosition())
                    .put("LATERAL decorrelation: cannot determine outer data source");
        }
        if (outerJm.getAlias() != null) {
            outerRefBase.setAlias(outerJm.getAlias());
        }
        ExpressionNode alias = outerRefBase.getAlias();
        if (alias == null) {
            alias = outerRefBase.getTableNameExpr();
        }
        if (alias != null) {
            outerRefBase.addModelAliasIndex(alias, 0);
        }
        ObjList<CharSequence> srcKeys = outerJm.getAliasToColumnMap().keys();
        for (int i = 0, n = srcKeys.size(); i < n; i++) {
            outerRefBase.addField(outerJm.getAliasToColumnMap().get(srcKeys.getQuick(i)));
        }
        return outerRefBase;
    }

    private IQueryModel createSharedRef(QueryModel delegate) {
        if (sharedModels.add(delegate)) {
            return delegate;
        }
        QueryModelWrapper wrapper = queryModelWrapperPool.next();
        delegate.getSharedRefs().add(wrapper);
        wrapper.of(delegate, delegate.getSharedRefs().size());
        return wrapper;
    }

    // Pass 2: bottom-up traversal. Recurses into nested/union models first, then
    // processes lateral joins at the current level. For each lateral join it:
    //  1. Builds a DISTINCT __qdb_outer_ref__ subquery from correlated columns
    //  2. Calls pushDownOuterRefs to extract correlated predicates from WHERE,
    //     compensate GROUP BY / DISTINCT / SAMPLE BY / LATEST BY / window functions
    //  3. Rewrites correlated column references to use __qdb_outer_ref__ alias
    //  4. Creates alignment join criteria (lateral.col = outer.col)
    //  5. Degrades the lateral join type to a regular join
    // Bottom-up order ensures nested laterals are decorrelated before their parents.
    private void decorrelate(
            IQueryModel model,
            int lateralDepth,
            IQueryModel parent,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        if (model.getNestedModel() != null) {
            decorrelate(model.getNestedModel(), lateralDepth, model, sqlExecutionContext);
        }
        if (model.getUnionModel() != null) {
            decorrelate(model.getUnionModel(), lateralDepth, parent, sqlExecutionContext);
        }

        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            IQueryModel joinModel = model.getJoinModels().getQuick(i);
            if (IQueryModel.isLateralJoin(joinModel.getJoinType())) {
                IQueryModel topInner = joinModel.getNestedModel();
                assert topInner != null;

                // bottom up
                decorrelate(topInner, lateralDepth + 1, null, sqlExecutionContext);

                boolean isLeft = joinModel.getJoinType() == IQueryModel.JOIN_LATERAL_LEFT;

                outerCols.clear();
                buildOuterColsFromCorrelatedColumns(joinModel, model, outerCols);
                if (outerCols.size() == 0) {
                    joinModel.setJoinType(toDegradedJoinType(joinModel.getJoinType()));
                    continue;
                }

                int depth = lateralDepth + 1;
                outerToInnerAlias.clear();
                if (outerColSuffix.size() > 0) {
                    outerColSuffix.clear();
                }
                IQueryModel outerRefSubquery = queryModelPool.next();
                outerRefSubquery.setDistinct(true);
                characterStore.newEntry();
                characterStore.put(OUTER_REF_PREFIX).put(outerRefId++);
                CharSequence outerRefAlias = characterStore.toImmutable();

                for (int j = 0, m = outerCols.size(); j < m; j++) {
                    addColumnToOuterRefSelect(outerRefAlias, outerRefSubquery, outerCols.getQuick(j));
                }

                setupOuterRefDataSource(outerRefSubquery, model, joinModel.getCorrelatedColumns());
                final boolean hasLaterNullingJoin = lastMasterNullingJoin(model.getJoinModels()) > i;
                pushOuterWhereToRefBases(model, outerRefSubquery, hasLaterNullingJoin ? i - 1 : -1, sqlExecutionContext);

                IQueryModel outerRefJoinModel = queryModelPool.next();
                outerRefJoinModel.setJoinType(IQueryModel.JOIN_CROSS);
                outerRefJoinModel.setNestedModel(outerRefSubquery);
                outerRefJoinModel.setNestedModelIsSubQuery(true);
                ExpressionNode outerRefAliasExpr = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, outerRefAlias, 0, 0
                );
                outerRefJoinModel.setAlias(outerRefAliasExpr);
                mainOuterRefJoins.add(outerRefJoinModel);

                // Push down outer refs
                boolean isPerSidePush = canPerSidePush(topInner, depth);
                int scalarBodyKind = scalarAggregateBodyKind(topInner, true);
                final boolean isTrivialOnCondition = isTrivialJoinCondition(joinModel.getJoinCriteria());
                final boolean isPromotedScalarBody = scalarBodyKind != SCALAR_BODY_NONE
                        && (isLeft || (isTrivialOnCondition && !scalarCountFilterLiftable));
                // lifted before push-down: nested calls reset the liftable field, and the
                // LIMIT rewrite folds a row_number filter into the same WHERE, which must
                // not enter the lifted conjunction
                final ExpressionNode liftedScalarCountFilters =
                        isPromotedScalarBody
                                && scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY
                                && scalarCountFilterLiftable
                                ? liftNonTotalFilters(topInner)
                                : null;
                final CharSequence liftedCountColAlias = liftedScalarCountFilters != null
                        ? topInner.getBottomUpColumns().getQuick(0).getAlias()
                        : null;
                scalarCountGuard = null;
                scalarCountGuardBlocker = null;
                scalarCountGuardDisarmed = false;
                int templateBase = templateBuffer.size();
                if (scalarBodyKind != SCALAR_BODY_NONE) {
                    final int outputColumnCount = buildCountTemplates(topInner, depth);
                    if (isLeft && !isTrivialOnCondition && !hasLaterNullingJoin) {
                        retainBaseCompatibleCountTemplates(templateBase, outputColumnCount);
                    }
                }
                CharSequence perSideCloneAlias = null;
                if (isPerSidePush) {
                    perSideCloneAlias = pushDownPerSidePush(
                            topInner, outerToInnerAlias, outerRefJoinModel, isLeft, depth
                    );
                } else {
                    pushDownOuterRefs(
                            null, topInner, outerToInnerAlias, isLeft,
                            outerRefJoinModel, joinModel, depth
                    );
                }

                ExpressionNode originalOnCondition = joinModel.getJoinCriteria();

                topInner = joinModel.getNestedModel();
                CharSequence lateralAlias = joinModel.getAlias() != null
                        ? joinModel.getAlias().token : null;
                final boolean isSelfCompensatedOuter = hasLaterNullingJoin
                        && (isLeft || isPromotedScalarBody)
                        && scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY
                        && templateBuffer.size() > templateBase;
                if (isSelfCompensatedOuter) {
                    rejectCorrelatedScalarCountLimit();
                    if (outerRefJoinModel.getNestedModel() instanceof QueryModel subquery) {
                        sharedModels.add(subquery);
                    }
                    final IQueryModel driverCopy = cloneOuterRef(outerRefJoinModel);
                    final CharSequence driverAlias = driverCopy.getAlias().token;
                    final CharacterStoreEntry innerAliasEntry = characterStore.newEntry();
                    innerAliasEntry.put(RELATION_ALIAS_PREFIX).put(outerRefId++);
                    final ExpressionNode sInnerAlias = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, innerAliasEntry.toImmutable(), 0, joinModel.getModelPosition()
                    );

                    ExpressionNode sInnerCriteria = null;
                    ExpressionNode joinCriteria = null;
                    tagAliasMap.clear();
                    for (int j = 0, m = outerCols.size(); j < m; j++) {
                        ExpressionNode outerCol = outerCols.getQuick(j);
                        CharSequence outerRefColAlias = outerToInnerAlias.get(outerCol.token);
                        CharSequence selectAlias;
                        if (perSideCloneAlias != null) {
                            selectAlias = outerRefColAlias;
                        } else {
                            ExpressionNode outerRefNode = expressionNodePool.next().of(
                                    ExpressionNode.LITERAL, outerRefColAlias, 0, 0
                            );
                            selectAlias = ensureColumnInSelect(topInner, outerRefNode, outerRefColAlias);
                        }
                        final CharSequence driverColName = cloneColumnName(driverAlias, outerCol.token);
                        final CharSequence qualifiedDriverCol = qualifyWithAlias(driverAlias, driverColName);
                        tagAliasMap.put(outerCol.token, qualifiedDriverCol);

                        final ExpressionNode innerEq = createBinaryOp(
                                "=",
                                expressionNodePool.next().of(
                                        ExpressionNode.LITERAL,
                                        qualifyWithAlias(sInnerAlias.token, selectAlias),
                                        0,
                                        0
                                ),
                                expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedDriverCol, 0, 0)
                        );
                        sInnerCriteria = sInnerCriteria == null ? innerEq : createBinaryOp("and", sInnerCriteria, innerEq);

                        final ExpressionNode outerEq = createBinaryOp(
                                "=",
                                expressionNodePool.next().of(
                                        ExpressionNode.LITERAL,
                                        qualifyWithAlias(lateralAlias, driverColName),
                                        0,
                                        0
                                ),
                                ExpressionNode.deepClone(expressionNodePool, outerCol)
                        );
                        joinCriteria = joinCriteria == null ? outerEq : createBinaryOp("and", joinCriteria, outerEq);
                    }

                    final ExpressionNode liftedFilter = liftedScalarCountFilters != null
                            ? replaceLateralCountPlaceholder(
                            liftedScalarCountFilters,
                            qualifyWithAlias(sInnerAlias.token, liftedCountColAlias)
                    )
                            : null;
                    final IQueryModel wrapper = buildSelfCompensatedScalarWrapper(
                            topInner,
                            driverCopy,
                            sInnerAlias,
                            sInnerCriteria,
                            outerToInnerAlias,
                            false,
                            templateBase,
                            scalarCountGuard,
                            liftedFilter,
                            depth,
                            joinModel.getModelPosition()
                    );
                    joinModel.setNestedModel(wrapper);
                    joinModel.setNestedModelIsSubQuery(true);
                    outerRefCopyWrappers.add(joinModel);

                    if (originalOnCondition != null
                            && !(isPromotedScalarBody && !isLeft && isTrivialOnCondition)) {
                        if (hasCorrelatedExprAtDepth(originalOnCondition, depth)) {
                            originalOnCondition = rewriteOuterRefs(originalOnCondition, outerToInnerAlias, depth);
                        }
                        joinCriteria = joinCriteria == null
                                ? originalOnCondition
                                : createBinaryOp("and", joinCriteria, originalOnCondition);
                    }
                    joinModel.setJoinCriteria(joinCriteria);
                    joinModel.setJoinType(toDegradedJoinType(joinModel.getJoinType()));
                } else {
                    ExpressionNode joinCriteria = null;
                    for (int j = 0, m = outerCols.size(); j < m; j++) {
                        ExpressionNode outerCol = outerCols.getQuick(j);
                        CharSequence outerRefColAlias = outerToInnerAlias.get(outerCol.token);
                        CharSequence selectAlias;
                        if (perSideCloneAlias != null) {
                            // pushDownPerSidePush already chained the key through
                            // every projection layer and recorded the topInner-visible
                            // alias; re-resolving the bare name here could capture a
                            // same-named user column
                            selectAlias = outerRefColAlias;
                        } else {
                            ExpressionNode outerRefNode = expressionNodePool.next().of(
                                    ExpressionNode.LITERAL, outerRefColAlias, 0, 0
                            );
                            selectAlias = ensureColumnInSelect(topInner, outerRefNode, outerRefColAlias);
                        }
                        CharSequence qualifiedInnerCol;
                        if (lateralAlias != null) {
                            characterStore.newEntry();
                            characterStore.put(lateralAlias).put('.').put(selectAlias);
                            qualifiedInnerCol = characterStore.toImmutable();
                        } else {
                            qualifiedInnerCol = selectAlias;
                        }
                        ExpressionNode innerRef = expressionNodePool.next().of(
                                ExpressionNode.LITERAL, qualifiedInnerCol, 0, 0
                        );
                        ExpressionNode outerRef = ExpressionNode.deepClone(expressionNodePool, outerCol);
                        ExpressionNode eq = createBinaryOp("=", innerRef, outerRef);
                        joinCriteria = joinCriteria == null ? eq : createBinaryOp("and", joinCriteria, eq);
                    }

                    if (originalOnCondition != null
                            && !(isPromotedScalarBody && !isLeft && isTrivialOnCondition)) {
                        if (hasCorrelatedExprAtDepth(originalOnCondition, depth)) {
                            originalOnCondition = rewriteOuterRefs(originalOnCondition, outerToInnerAlias, depth);
                        }
                        joinCriteria = joinCriteria == null
                                ? originalOnCondition
                                : createBinaryOp("and", joinCriteria, originalOnCondition);
                    }
                    joinModel.setJoinCriteria(joinCriteria);

                    // Degrade join type
                    joinModel.setJoinType(toDegradedJoinType(joinModel.getJoinType()));

                    excludeGeneratedColumnsFromWildcard(topInner);
                    topInner.setOuterRefWildcardExcluded(true);

                    if (isPromotedScalarBody) {
                        promoteToLeftOuterJoin(joinModel);
                    }
                    if ((isLeft || isPromotedScalarBody) && templateBuffer.size() > templateBase) {
                        IQueryModel selectModel = (model.getBottomUpColumns().size() > 0 || parent == null)
                                ? model : parent;
                        rejectCorrelatedScalarCountLimit();
                        if (!isLeft && scalarCountGuard != null) {
                            ExpressionNode guardFilter = ExpressionNode.deepClone(expressionNodePool, scalarCountGuard);
                            ExpressionNode where = model.getWhereClause();
                            model.setWhereClause(where == null
                                    ? guardFilter
                                    : createBinaryOp("and", where, guardFilter));
                        }
                        selectModel.setLateralCountCoalesceRequired(true);
                        selectModel.setLateralCountCoalesceGuard(
                                andScalarCountGuard(liftedScalarCountFilters)
                        );
                        transferCountTemplates(selectModel, joinModel.getAlias(), templateBase);
                    } else {
                        templateBuffer.setPos(templateBase);
                    }
                }
            } else if (joinModel.getNestedModel() != null) {
                decorrelate(joinModel.getNestedModel(), lateralDepth, null, sqlExecutionContext);
            }
        }
    }

    // Decorrelates every branch of a set-operation chain independently. Each uncorrelated branch
    // joins the shared outer-ref driver directly so its aggregates, constants, LIMITs, and outer
    // joins run unmodified. Each correlated scalar-aggregate branch self-compensates via
    // buildSelfCompensatedScalarWrapper() so empty-input rows exist before UNION/EXCEPT/INTERSECT
    // combines branches.
    private void decorrelateSetOp(
            IQueryModel parent,
            IQueryModel firstBranch,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            IQueryModel outerRefJoinModel,
            IQueryModel lateralJoinModel,
            int depth
    ) throws SqlException {
        final QueryModel outerRefSubquery = (QueryModel) outerRefJoinModel.getNestedModel();
        if (!outerRefRenamingLayers.contains(outerRefSubquery)) {
            sharedModels.add(outerRefSubquery);
        }
        IQueryModel newHead = null;
        IQueryModel prevResult = null;
        IQueryModel branch = firstBranch;
        boolean isFirstBranch = true;
        while (branch != null) {
            final IQueryModel nextBranch = branch.getUnionModel();
            final int nextSetOpType = branch.getSetOperationType();
            branch.setUnionModel(null);
            branch.setSetOperationType(IQueryModel.SET_OPERATION_UNION_ALL);

            final IQueryModel resultBranch;
            if (isFirstBranch) {
                resultBranch = decorrelateSetOpBranch(
                        branch, outerToInnerAlias, outerRefJoinModel, depth
                );
            } else {
                final IQueryModel branchOuterRef = cloneOuterRef(outerRefJoinModel);
                final CharSequence cloneAlias = branchOuterRef.getAlias().token;
                final int aliasSaveBase = saveAndRemapOuterToInnerAlias(cloneAlias);
                rebuildGroupingCols();
                try {
                    resultBranch = decorrelateSetOpBranch(
                            branch, outerToInnerAlias, branchOuterRef, depth
                    );
                } finally {
                    restoreOuterToInnerAlias(aliasSaveBase);
                    rebuildGroupingCols();
                }
            }

            resultBranch.setSetOperationType(nextSetOpType);
            if (prevResult == null) {
                newHead = resultBranch;
            } else {
                prevResult.setUnionModel(resultBranch);
            }
            prevResult = resultBranch;
            branch = nextBranch;
            isFirstBranch = false;
        }

        assert newHead != null;
        if (newHead != firstBranch) {
            assert newHead.getAlias() == null;
            newHead.setAlias(firstBranch.getAlias());
            if (parent != null) {
                parent.setNestedModel(newHead);
            } else {
                lateralJoinModel.setNestedModel(newHead);
            }
        }
    }

    private IQueryModel decorrelateSetOpBranch(
            IQueryModel branch,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            IQueryModel branchOuterRef,
            int depth
    ) throws SqlException {
        if (!branch.isCorrelatedAtDepth(depth)) {
            return wrapUncorrelatedSetOpBranch(branch, branchOuterRef, outerToInnerAlias);
        }

        if (uncorrelatedSetOpWrappers.contains(branch)) {
            final IQueryModel from = branch.getNestedModel();
            final IQueryModel branchJoin = from.getJoinModels().getQuick(1);
            final IQueryModel innerBranch = branchJoin.getNestedModel();
            assert !from.getNestedModel().isCorrelatedAtDepth(depth);
            assert innerBranch.isCorrelatedAtDepth(depth);
            final CharSequence branchAlias = branchJoin.getAlias().token;
            final IQueryModel decorrelatedInner = decorrelateSetOpBranch(
                    innerBranch, outerToInnerAlias, branchOuterRef, depth
            );
            final ObjList<CharSequence> keys = outerToInnerAlias.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                final CharSequence colAlias = outerToInnerAlias.get(keys.getQuick(i));
                final ExpressionNode colNode = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, colAlias, 0, 0
                );
                final CharSequence subAlias = ensureColumnInSelect(decorrelatedInner, colNode, colAlias);
                final QueryColumn col = queryColumnPool.next().of(
                        colAlias,
                        expressionNodePool.next().of(
                                ExpressionNode.LITERAL,
                                qualifyWithAlias(branchAlias, subAlias),
                                0,
                                0
                        ),
                        true
                );
                col.setGenerated(true);
                branch.addBottomUpColumn(col);
            }
            excludeGeneratedColumnsFromWildcard(decorrelatedInner);
            decorrelatedInner.setOuterRefWildcardExcluded(true);
            branchJoin.setNestedModel(decorrelatedInner);
            return branch;
        }

        if (correlatedSetOpWrappers.contains(branch)) {
            final IQueryModel flatWrapper = branch.getNestedModel();
            final IQueryModel inner = flatWrapper.getNestedModel();
            assert inner != null && inner.isCorrelatedAtDepth(depth);
            final IQueryModel innerHolder = queryModelPool.next();
            innerHolder.setNestedModel(inner);
            pushDownOuterRefs(null, inner, outerToInnerAlias, false, branchOuterRef, innerHolder, depth);
            final IQueryModel decorrelatedInner = innerHolder.getNestedModel();
            appendSetOpProjectedKeys(branch, decorrelatedInner, outerToInnerAlias);
            excludeGeneratedColumnsFromWildcard(decorrelatedInner);
            decorrelatedInner.setOuterRefWildcardExcluded(true);
            flatWrapper.setNestedModel(decorrelatedInner);
            return branch;
        }

        final int scalarBodyKind = scalarAggregateBodyKind(branch, true);
        if (scalarBodyKind == SCALAR_BODY_NONE) {
            if (!isScalarBodyDroppedByLimit && isScalarAggregateBranch(branch, depth)) {
                throw SqlException.$(
                        scalarAggregateErrorPosition(branch),
                        "uncompensatable scalar aggregate in a set operation is not supported in a correlated LATERAL sub-query"
                );
            }
            final IQueryModel branchHolder = queryModelPool.next();
            branchHolder.setNestedModel(branch);
            pushDownOuterRefs(null, branch, outerToInnerAlias, false, branchOuterRef, branchHolder, depth);
            final IQueryModel decorrelated = branchHolder.getNestedModel();
            assert decorrelated.getBottomUpColumns().size() > 0;
            if (!scalarSetOpWrappers.contains(decorrelated) && isWildcard(decorrelated.getBottomUpColumns())) {
                return wrapCorrelatedSetOpBranch(decorrelated, outerToInnerAlias);
            }
            return decorrelated;
        }

        final ExpressionNode liftedScalarCountFilters =
                scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY && scalarCountFilterLiftable
                        ? liftNonTotalFilters(branch)
                        : null;
        final CharSequence liftedCountColAlias = liftedScalarCountFilters != null
                ? branch.getBottomUpColumns().getQuick(0).getAlias()
                : null;

        final int templateBase = templateBuffer.size();
        buildCountTemplates(branch, depth, true);
        if (hasSkippedCountTemplate) {
            templateBuffer.setPos(templateBase);
            throw SqlException.$(
                    scalarAggregateErrorPosition(branch),
                    "uncompensatable scalar aggregate in a set operation is not supported in a correlated LATERAL sub-query"
            );
        }

        final ExpressionNode savedScalarCountGuard = scalarCountGuard;
        final ExpressionNode savedScalarCountGuardBlocker = scalarCountGuardBlocker;
        final boolean savedScalarCountGuardDisarmed = scalarCountGuardDisarmed;
        scalarCountGuard = null;
        scalarCountGuardBlocker = null;
        scalarCountGuardDisarmed = false;

        final IQueryModel branchHolder = queryModelPool.next();
        branchHolder.setNestedModel(branch);
        final ExpressionNode branchGuard;
        try {
            pushDownOuterRefs(null, branch, outerToInnerAlias, false, branchOuterRef, branchHolder, depth);
            if (scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY) {
                rejectCorrelatedScalarCountLimit();
            }
            branchGuard = scalarCountGuard;
        } catch (SqlException e) {
            templateBuffer.setPos(templateBase);
            throw e;
        } finally {
            scalarCountGuard = savedScalarCountGuard;
            scalarCountGuardBlocker = savedScalarCountGuardBlocker;
            scalarCountGuardDisarmed = savedScalarCountGuardDisarmed;
        }

        final IQueryModel sInnerTop = branchHolder.getNestedModel();
        final IQueryModel driverCopy = cloneOuterRef(branchOuterRef);
        final CharSequence driverAlias = driverCopy.getAlias().token;
        final CharacterStoreEntry innerAliasEntry = characterStore.newEntry();
        innerAliasEntry.put(RELATION_ALIAS_PREFIX).put(outerRefId++);
        final ExpressionNode sInnerAlias = expressionNodePool.next().of(
                ExpressionNode.LITERAL, innerAliasEntry.toImmutable(), 0, branch.getModelPosition()
        );

        ExpressionNode sInnerCriteria = null;
        tagAliasMap.clear();
        final ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
        for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
            final CharSequence key = oKeys.getQuick(ok);
            final CharSequence branchColAlias = outerToInnerAlias.get(key);
            final ExpressionNode branchColNode = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, branchColAlias, 0, 0
            );
            final CharSequence subAlias = ensureColumnInSelect(sInnerTop, branchColNode, branchColAlias);
            final CharSequence driverColName = cloneColumnName(driverAlias, key);
            final CharSequence qualifiedDriverCol = qualifyWithAlias(driverAlias, driverColName);
            tagAliasMap.put(key, qualifiedDriverCol);

            final ExpressionNode eq = createBinaryOp(
                    "=",
                    expressionNodePool.next().of(
                            ExpressionNode.LITERAL,
                            qualifyWithAlias(sInnerAlias.token, subAlias),
                            0,
                            0
                    ),
                    expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedDriverCol, 0, 0)
            );
            sInnerCriteria = sInnerCriteria == null ? eq : createBinaryOp("and", sInnerCriteria, eq);
        }

        final ExpressionNode liftedFilter = liftedScalarCountFilters != null
                ? replaceLateralCountPlaceholder(
                liftedScalarCountFilters,
                qualifyWithAlias(sInnerAlias.token, liftedCountColAlias)
        )
                : null;
        return buildSelfCompensatedScalarWrapper(
                sInnerTop,
                driverCopy,
                sInnerAlias,
                sInnerCriteria,
                outerToInnerAlias,
                true,
                templateBase,
                branchGuard,
                liftedFilter,
                depth,
                branch.getModelPosition()
        );
    }

    private CharSequence ensureColumnInSelect(
            IQueryModel model,
            ExpressionNode colExpr,
            CharSequence preferredAlias
    ) throws SqlException {
        ObjList<QueryColumn> cols = model.getBottomUpColumns();
        if (cols.size() == 0 || hasBareWildcard(cols)) {
            return preferredAlias;
        }
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn existing = cols.getQuick(i);
            if (ExpressionNode.compareNodesExact(existing.getAst(), colExpr)
                    || (existing.isGenerated() && Chars.equalsIgnoreCase(existing.getAlias(), preferredAlias))) {
                return existing.getAlias();
            }
        }

        if (colExpr.type == ExpressionNode.LITERAL) {
            CharSequence unqualifiedName = unqualify(colExpr.token);
            for (int i = 0, n = cols.size(); i < n; i++) {
                QueryColumn existing = cols.getQuick(i);
                ExpressionNode ast = existing.getAst();
                if (ast != null
                        && ast.type == ExpressionNode.LITERAL
                        && Chars.equalsIgnoreCase(unqualify(ast.token), unqualifiedName)) {
                    return existing.getAlias();
                }
            }
        }
        ExpressionNode cloned = ExpressionNode.deepClone(expressionNodePool, colExpr);
        CharSequence alias = createColumnAlias(preferredAlias, model);
        QueryColumn qc = queryColumnPool.next().of(alias, cloned);
        qc.setGenerated(true);
        model.addBottomUpColumn(qc);
        return alias;
    }

    private CharSequence ensureCountCarrier(ExpressionNode aggNode) throws SqlException {
        IQueryModel aggModel = carrierChain.getQuick(carrierChain.size() - 1);
        ObjList<QueryColumn> aggColumns = aggModel.getBottomUpColumns();
        for (int i = 0, n = aggColumns.size(); i < n; i++) {
            QueryColumn existing = aggColumns.getQuick(i);
            if (existing.isGenerated()
                    && Chars.startsWith(existing.getAlias(), COUNT_CARRIER_PREFIX)
                    && ExpressionNode.compareNodesExact(existing.getAst(), aggNode)) {
                return existing.getAlias();
            }
        }
        characterStore.newEntry();
        characterStore.put(COUNT_CARRIER_PREFIX).put(carrierId++);
        CharSequence baseAlias = characterStore.toImmutable();
        CharSequence alias = SqlUtil.createColumnAlias(
                characterStore,
                baseAlias,
                -1,
                carrierAliases,
                carrierAliasSequenceMap,
                false
        );
        carrierAliases.add(alias);
        addCarrierColumn(aggModel, alias, ExpressionNode.deepClone(expressionNodePool, aggNode));
        for (int li = carrierChain.size() - 2; li >= 0; li--) {
            addCarrierColumn(carrierChain.getQuick(li), alias, expressionNodePool.next().of(
                    ExpressionNode.LITERAL, alias, 0, aggNode.position
            ));
        }
        return alias;
    }

    // Returns the name under which the projection of the FROM sub-query of a layer passes on the column of
    // the copy of the outer-ref join that colExpr reads, the copy that terminateWithTaggedPrefix() gives the
    // sub-query: the joins after the sub-query read the column as their tag. A bare wildcard passes the
    // copy's columns on only while the copy is there, and Pass 3 removes a copy whose columns equal inner
    // columns. tryEliminateOuterRefInBranch() then makes a column that a projection names read the inner
    // equivalent, and keeps the names that a wildcard passed on only at the top of a join branch, which a
    // FROM sub-query is not. So a projection with a bare wildcard names the column next to the wildcard,
    // hidden from it, as wrapWithOuterRefCopy() names the columns of its copy. While the copy stays, the
    // wildcard passes on a column of the same name, and rewriteSelectClause() renames the hidden column.
    private CharSequence ensureBaseTagColumn(
            IQueryModel projection,
            ExpressionNode colExpr,
            CharSequence preferredAlias
    ) throws SqlException {
        if (!hasBareWildcard(projection.getBottomUpColumns())) {
            return ensureColumnInSelect(projection, colExpr, preferredAlias);
        }
        // each copy has columns of its own, so no column of the projection reads colExpr yet
        final CharSequence alias = createColumnAlias(preferredAlias, projection);
        final QueryColumn column = queryColumnPool.next().of(alias, ExpressionNode.deepClone(expressionNodePool, colExpr), false);
        column.setGenerated(true);
        projection.addBottomUpColumn(column);
        return alias;
    }

    // Inserts a synthetic key column by identity: existing columns match only
    // when they are themselves generated and their AST is exactly equal. There
    // is deliberately no basename fallback against user columns, so no user
    // column of any spelling can capture the key. The returned alias is the
    // one actually registered (post-dedupe) and must be chained by callers.
    private CharSequence ensureGeneratedKeyColumn(
            IQueryModel model,
            ExpressionNode colExpr,
            CharSequence preferredAlias
    ) throws SqlException {
        return ensureGeneratedKeyColumn(model, colExpr, preferredAlias, true);
    }

    private CharSequence ensureGeneratedKeyColumn(
            IQueryModel model,
            ExpressionNode colExpr,
            CharSequence preferredAlias,
            boolean includeIntoWildcard
    ) throws SqlException {
        ObjList<QueryColumn> cols = model.getBottomUpColumns();
        if (cols.size() == 0 || hasBareWildcard(cols)) {
            return preferredAlias;
        }
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn existing = cols.getQuick(i);
            if (existing.isGenerated() && ExpressionNode.compareNodesExact(existing.getAst(), colExpr)) {
                return existing.getAlias();
            }
        }
        CharSequence alias = createColumnAlias(preferredAlias, model);
        QueryColumn qc = queryColumnPool.next().of(alias, colExpr, includeIntoWildcard);
        qc.setGenerated(true);
        model.addBottomUpColumn(qc);
        return alias;
    }

    // Makes the layer, or the first layer below it that has a projection, pass on the column source of the
    // FROM clause scope at the bottom of the layers below it, and returns whether a wildcard of the layer
    // above includes the column. A layer passes the column on through a column of its own that reads it, or
    // through a wildcard over a table that has it; failing both, attachLiftCarriers() adds a hidden column
    // that reads it. The binding placeholder liftBindingToken(bindingId) stands for the name of the column
    // that passes it on, which only rewriteSelectClause() settles, as it renames the columns of a wildcard
    // that share a name: bindLiftedColumns() and bindLiftedJoinCriteria() read the name off the translated
    // layers.
    private boolean exposeLiftedColumn(IQueryModel layer, CharSequence source, IQueryModel scope, int bindingId, int position) {
        final IQueryModel projection = projectionLayer(layer, scope);
        final ObjList<QueryColumn> columns = projection.getBottomUpColumns();
        // the parser puts a projection over every FROM clause
        assert columns.size() > 0;
        final IQueryModel below = projectionLayer(projection.getNestedModel(), scope);
        if (below == scope) {
            final int relation = scopeRelationIndex(source, scope);
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn column = columns.getQuick(i);
                final ExpressionNode ast = column.getAst();
                if (ast.type != ExpressionNode.LITERAL) {
                    continue;
                }
                if (!ast.isWildcard()) {
                    if (isSameScopeColumn(ast.token, source, scope)) {
                        return column.isIncludeIntoWildcard();
                    }
                } else if (relation > -1
                        && isWildcardOf(ast, relation, scope)
                        && isWildcardColumnOfTable(scope.getJoinModels().getQuick(relation), unqualify(source))) {
                    return true;
                }
            }
            scheduleLiftCarrier(projection, source, source, scope, position);
            return false;
        }
        if (exposeLiftedColumn(below, source, scope, bindingId, position) && hasBareWildcard(columns)) {
            // the wildcard passes on the column that the layer below includes into it
            return true;
        }
        scheduleLiftCarrier(projection, liftBindingToken(bindingId), source, scope, position);
        return false;
    }

    // Handles the joins of the layer from firstJoinIndex on
    private void extractCorrelatedFromInnerJoins(
            IQueryModel inner,
            int firstJoinIndex,
            ObjList<ExpressionNode> correlated,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        for (int i = firstJoinIndex, n = inner.getJoinModels().size(); i < n; i++) {
            IQueryModel jm = inner.getJoinModels().getQuick(i);
            ExpressionNode joinCriteria = jm.getJoinCriteria();
            if (joinCriteria != null && hasCorrelatedExprAtDepth(joinCriteria, depth)) {
                int jt = jm.getJoinType();
                if (jt == IQueryModel.JOIN_INNER || jt == IQueryModel.JOIN_CROSS) {
                    // INNER/CROSS: split ON into correlated/non-correlated, then:
                    //  - pure outer predicates (allLiteralsAreCorrelated) → extract
                    //    to __qdb_outer_ref__0 criteria for early filtering
                    //  - mixed predicates (inner + outer cols) → rewrite in place
                    // Example ON: a.order_id = o.id AND o.status = 'ACTIVE'
                    //  → mixed: a.order_id = __qdb_outer_ref__0_id (stays in ON)
                    //  → pure:  o.status = 'ACTIVE' (→ __qdb_outer_ref__0 criteria)
                    innerJoinCorrelated.clear();
                    innerJoinNonCorrelated.clear();
                    extractCorrelatedPredicates(joinCriteria, innerJoinCorrelated, innerJoinNonCorrelated, depth);

                    if (innerJoinCorrelated.size() > 0) {
                        for (int ci = 0, cn = innerJoinCorrelated.size(); ci < cn; ci++) {
                            ExpressionNode pred = innerJoinCorrelated.getQuick(ci);
                            if (allLiteralsAreCorrelated(pred, depth)) {
                                correlated.add(pred);
                            } else {
                                ExpressionNode rewritten = rewriteOuterRefs(pred, outerToInnerAlias, depth);
                                innerJoinNonCorrelated.add(rewritten);
                            }
                        }
                        jm.setJoinCriteria(innerJoinNonCorrelated.size() > 0
                                ? conjoin(innerJoinNonCorrelated) : null);
                    }
                } else {
                    jm.setJoinCriteria(rewriteOuterRefs(joinCriteria, outerToInnerAlias, depth));
                }
            }
        }
    }

    private void extractCorrelatedPredicates(
            ExpressionNode expr,
            ObjList<ExpressionNode> correlated,
            ObjList<ExpressionNode> nonCorrelated,
            int depth
    ) {
        if (expr == null) {
            return;
        }
        splitAndPredicates(expr, nonCorrelated);
        for (int i = nonCorrelated.size() - 1; i >= 0; i--) {
            ExpressionNode pred = nonCorrelated.getQuick(i);
            if (hasCorrelatedExprAtDepth(pred, depth)) {
                correlated.add(pred);
                nonCorrelated.remove(i);
            }
        }
    }

    private CharSequence findCountMarker(int originLayer, CharSequence originAlias) {
        ObjList<QueryColumn> columns = carrierChain.getQuick(originLayer - 1).getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn column = columns.getQuick(i);
            ExpressionNode ast = column.getAst();
            if (column.isGenerated()
                    && Chars.startsWith(column.getAlias(), LATERAL_COUNT_MARKER_PREFIX)
                    && ast != null
                    && ast.type == ExpressionNode.LITERAL
                    && Chars.equalsIgnoreCase(ast.token, originAlias)) {
                return column.getAlias();
            }
        }
        return null;
    }

    private CharSequence findEqualityPartner(ExpressionNode node, CharSequence target) {
        sqlNodeStack.clear();
        while (node != null) {
            if (SqlKeywords.isAndKeyword(node.token)) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                if (Chars.equals(node.token, "=") && node.lhs != null && node.rhs != null) {
                    if (node.lhs.type == ExpressionNode.LITERAL
                            && Chars.equalsIgnoreCase(node.lhs.token, target)
                            && node.rhs.type == ExpressionNode.LITERAL) {
                        return node.rhs.token;
                    }
                    if (node.rhs.type == ExpressionNode.LITERAL
                            && Chars.equalsIgnoreCase(node.rhs.token, target)
                            && node.lhs.type == ExpressionNode.LITERAL) {
                        return node.lhs.token;
                    }
                }
                node = sqlNodeStack.poll();
            }
        }
        return null;
    }

    private int findEquatedColumnRoot(int id) {
        int root = id;
        int parent = equatedColumnParents.getQuick(root);
        while (parent >= 0) {
            final int gp = equatedColumnParents.getQuick(parent);
            if (gp >= 0) {
                equatedColumnParents.setQuick(root, gp);
            }
            root = parent;
            parent = gp;
        }
        return root;
    }

    private int findGroupByFuncPosition(ExpressionNode node) {
        if (node == null
                || node.type == ExpressionNode.LITERAL
                || node.type == ExpressionNode.CONSTANT) {
            return -1;
        }
        if (isBareGroupByFunc(node)) {
            return Math.max(0, node.position);
        }
        final FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
        sqlNodeStack.clear();
        ExpressionNode current = node;
        while (current != null) {
            if (current.windowExpression != null || current.type == ExpressionNode.QUERY) {
                current = sqlNodeStack.poll();
                continue;
            }
            if (current.type == ExpressionNode.FUNCTION && cache.isGroupBy(current.token)) {
                return Math.max(0, current.position);
            }
            if (current.paramCount < 3) {
                if (current.rhs != null) {
                    sqlNodeStack.push(current.rhs);
                }
                if (current.lhs != null) {
                    current = current.lhs;
                    continue;
                }
            } else {
                // ExpressionNode stores args in reverse source order, so pushing 0..n-1
                // onto the LIFO stack pops the leftmost argument first.
                for (int i = 0, n = current.args.size(); i < n; i++) {
                    sqlNodeStack.push(current.args.getQuick(i));
                }
            }
            current = sqlNodeStack.poll();
        }
        return -1;
    }

    private CharSequence findInnerPhysicalColumn(
            ExpressionNode where,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) {
        if (where == null) {
            return null;
        }
        ObjList<CharSequence> keys = outerToInnerAlias.keys();
        CharSequence outerColToken = null;
        for (int i = 0, n = keys.size(); i < n; i++) {
            CharSequence key = keys.getQuick(i);
            if (key != null && Chars.equalsIgnoreCase(outerToInnerAlias.get(key), outerRefAlias)) {
                outerColToken = key;
                break;
            }
        }
        if (outerColToken == null) {
            return null;
        }
        return findEqualityPartner(where, outerColToken);
    }

    private ExpressionNode findOriginalOuterRef(
            CharSequence outerRefToken,
            ObjList<QueryColumn> outerRefCols
    ) {
        for (int k = 0, kn = outerRefCols.size(); k < kn; k++) {
            QueryColumn refCol = outerRefCols.getQuick(k);
            if (Chars.equalsIgnoreCase(refCol.getAlias(), outerRefToken)) {
                return refCol.getAst();
            }
        }
        return null;
    }

    private boolean hasAggregateFunctions(IQueryModel model) {
        ObjList<QueryColumn> cols = model.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn col = cols.getQuick(i);
            if (col instanceof WindowExpression) {
                continue;
            }
            if (findGroupByFuncPosition(col.getAst()) >= 0) {
                return true;
            }
        }
        return false;
    }

    // True when the criteria of the join that joinModel makes read, under a bare name that another
    // relation of the join layer has as well, a column of the projection of the branch that reads the
    // outer-ref join and that the removal of that join lifts, see liftBranchColumnRefs(). The optimiser
    // reports the name as ambiguous, which it no longer would once the branch lost the column.
    private boolean hasAmbiguousLiftedColumnRef(
            ExpressionNode node,
            IQueryModel branchTop,
            IQueryModel joinLayer,
            IQueryModel joinModel,
            CharSequence outerRefAlias
    ) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (Chars.indexOf(node.token, '.') >= 0) {
                return false;
            }
            final QueryColumn projected = branchTop.getAliasToColumnMap().get(node.token);
            return projected != null
                    && hasOuterRefLiteral(projected.getAst(), outerRefAlias)
                    && isResolvedByOtherRelation(node.token, joinLayer, joinModel);
        }
        if (hasAmbiguousLiftedColumnRef(node.lhs, branchTop, joinLayer, joinModel, outerRefAlias)
                || hasAmbiguousLiftedColumnRef(node.rhs, branchTop, joinLayer, joinModel, outerRefAlias)) {
            return true;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasAmbiguousLiftedColumnRef(node.args.getQuick(i), branchTop, joinLayer, joinModel, outerRefAlias)) {
                return true;
            }
        }
        return false;
    }

    // True when the expression reads a column. Constants, bind variables and
    // functions/operators over them evaluate identically in the outer projection;
    // anything naming a column does not, so such a LIMIT cannot be guarded there.
    private boolean hasColumnRef(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        sqlNodeStack.clear();
        sqlNodeStack.push(node);
        while (!sqlNodeStack.isEmpty()) {
            ExpressionNode n = sqlNodeStack.pop();
            if (n.type == ExpressionNode.LITERAL) {
                return true;
            }
            if (n.lhs != null) {
                sqlNodeStack.push(n.lhs);
            }
            if (n.rhs != null) {
                sqlNodeStack.push(n.rhs);
            }
            for (int i = 0, m = n.args.size(); i < m; i++) {
                sqlNodeStack.push(n.args.getQuick(i));
            }
        }
        return false;
    }

    private boolean hasCorrelatedExprAtDepth(ExpressionNode node, int depth) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.LITERAL) {
                if (node.lateralDepth == depth) {
                    return true;
                }
            } else if (node.type != ExpressionNode.QUERY) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
                if (node.windowExpression != null) {
                    ObjList<ExpressionNode> partitionBy = node.windowExpression.getPartitionBy();
                    for (int i = 0, n = partitionBy.size(); i < n; i++) {
                        sqlNodeStack.push(partitionBy.getQuick(i));
                    }
                    ObjList<ExpressionNode> winOrderBy = node.windowExpression.getOrderBy();
                    for (int i = 0, n = winOrderBy.size(); i < n; i++) {
                        sqlNodeStack.push(winOrderBy.getQuick(i));
                    }
                }
            }
            node = node.lhs != null ? node.lhs : (sqlNodeStack.poll());
        }
        return false;
    }

    // True when a conjunct that the lift of tryEliminateOuterRefInBranch() moves into the criteria of
    // the lateral join holds a sub-query: a criterion of the outer-ref join, or a conjunct that reads
    // the outer-ref join in the WHERE clause of a layer above the data source layer
    private boolean hasCorrelatedSubQuery(
            IQueryModel branchTop,
            IQueryModel dataSourceLayer,
            ExpressionNode outerRefCriteria,
            CharSequence outerRefAlias
    ) {
        if (hasSubQuery(outerRefCriteria)) {
            return true;
        }
        for (IQueryModel model = branchTop; model != null && model != dataSourceLayer; model = model.getNestedModel()) {
            if (hasCorrelatedSubQueryConjunct(model.getWhereClause(), outerRefAlias)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasCorrelatedSubQueryConjunct(ExpressionNode node, CharSequence outerRefAlias) {
        if (node == null) {
            return false;
        }
        if (SqlKeywords.isAndKeyword(node.token)) {
            return hasCorrelatedSubQueryConjunct(node.lhs, outerRefAlias) || hasCorrelatedSubQueryConjunct(node.rhs, outerRefAlias);
        }
        return hasSubQuery(node) && hasOuterRefLiteral(node, outerRefAlias);
    }

    private boolean hasEarlierQualifiedWildcardSource(
            IQueryModel model,
            ObjList<CharSequence> columnNames,
            int limit,
            ExpressionNode wildcard
    ) {
        for (int i = 0; i < limit; i++) {
            final QueryColumn column = model.getAliasToColumnMap().get(columnNames.getQuick(i));
            if (column == null || !column.isIncludeIntoWildcard()) {
                continue;
            }
            final ExpressionNode ast = column.getAst();
            if (ast != null
                    && ast.isWildcard()
                    && Chars.indexOfLastUnquoted(ast.token, '.') > -1
                    && Chars.equalsIgnoreCase(ast.token, wildcard.token)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasEarlierQualifiedWildcardSource(
            ObjList<QueryColumn> columns,
            int limit,
            ExpressionNode wildcard
    ) {
        for (int i = 0; i < limit; i++) {
            final ExpressionNode ast = columns.getQuick(i).getAst();
            if (ast != null
                    && ast.isWildcard()
                    && Chars.indexOfLastUnquoted(ast.token, '.') > -1
                    && Chars.equalsIgnoreCase(ast.token, wildcard.token)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasGroupingKeyRef(ExpressionNode node) {
        if (node == null || node.windowExpression != null || node.type == ExpressionNode.QUERY) {
            return false;
        }
        if (node.type == ExpressionNode.FUNCTION
                && functionParser.getFunctionFactoryCache().isGroupBy(node.token)) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return node.lateralDepth == 0;
        }
        if (node.paramCount < 3) {
            return hasGroupingKeyRef(node.lhs) || hasGroupingKeyRef(node.rhs);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasGroupingKeyRef(node.args.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // Mirrors the selection predicate of liftOuterRefExpressions(): true when branchTop projects
    // at least one non-generated column whose AST references outerRefAlias.
    private boolean hasLiftableOuterRefProjection(IQueryModel branchTop, CharSequence outerRefAlias) {
        final ObjList<QueryColumn> innerCols = branchTop.getBottomUpColumns();
        for (int j = 0, n = innerCols.size(); j < n; j++) {
            if (isLiftableOuterRefColumn(innerCols.getQuick(j), outerRefAlias)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasNonEqualityCorrelation(ExpressionNode where, int depth) {
        ExpressionNode node = where;
        while (node != null) {
            if (SqlKeywords.isAndKeyword(node.token)) {
                if (hasNonEqualityCorrelation(node.rhs, depth)) {
                    return true;
                }
                node = node.lhs;
            } else {
                return hasCorrelatedExprAtDepth(node, depth) && !Chars.equals(node.token, "=");
            }
        }
        return false;
    }

    // True when an aggregate SELECT layer has a grouping, sampling, latest-on, or window-join
    // clause on its non-subquery FROM chain, so empty input yields zero rows rather than a
    // single scalar-aggregate row.
    private boolean hasNonScalarAggregateInput(IQueryModel aggModel) {
        assert !aggModel.isNestedModelIsSubQuery();
        assert aggModel.getGroupBy().size() == 0;
        assert !isWindowJoin(aggModel);
        IQueryModel input = aggModel.getNestedModel();
        while (input != null) {
            assert input.getUnionModel() == null;
            if (isWindowJoin(input)
                    || input.getGroupBy().size() > 0
                    || input.getSampleBy() != null
                    || input.getFillStride() != null
                    || input.getLatestBy().size() > 0) {
                return true;
            }
            if (input.isNestedModelIsSubQuery()) {
                break;
            }
            input = input.getNestedModel();
        }
        return false;
    }

    // True when a conjunct of the filter is false whenever the columns of the models of the layer from lo to
    // hi are NULL, see isNullRejectingConjunct()
    private boolean hasNullRejectingConjunct(
            IQueryModel layer,
            ExpressionNode filter,
            int lo,
            int hi,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (filter == null) {
            return false;
        }
        splitAndPredicates(filter, nullRejectionConjuncts);
        for (int i = 0, n = nullRejectionConjuncts.size(); i < n; i++) {
            if (isNullRejectingConjunct(layer, nullRejectionConjuncts.getQuick(i), lo, hi, sqlExecutionContext)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasOrderByConflictInList(
            ObjList<ExpressionNode> orderBy,
            IQueryModel branchTop,
            CharSequence outerRefAlias
    ) {
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            final ExpressionNode orderCol = orderBy.getQuick(i);
            if (SqlOptimiser.parseOrderByPosition(orderCol.token) != Numbers.INT_NULL) {
                return true;
            }
            final QueryColumn column = branchTop.getAliasToColumnMap().get(orderCol.token);
            if (column != null && isLiftableOuterRefColumn(column, outerRefAlias)) {
                return true;
            }
        }
        return false;
    }

    // True when branchTop's ORDER BY clause cannot survive liftOuterRefExpressions(): either it
    // contains a positional ordinal (which shifts or goes out of range once columns are removed
    // from branchTop) or it names the alias of a lifted column that liftOuterRefExpressions()
    // removes (including one reading only mapped outer-ref columns). Walks the same projection
    // chain as SqlOptimiser.rewriteOrderByPosition(branchTop) so an inner sub-query's ORDER BY
    // below branchTop does not block Pass 3 elimination.
    private boolean hasOrderByConflictWithLiftedProjection(IQueryModel branchTop, CharSequence outerRefAlias) {
        IQueryModel base = branchTop;
        while (base != null && base.getBottomUpColumns().size() > 0) {
            if (hasOrderByConflictInList(base.getOrderBy(), branchTop, outerRefAlias)) {
                return true;
            }
            base = base.getNestedModel();
        }
        return base != null && hasOrderByConflictInList(base.getOrderBy(), branchTop, outerRefAlias);
    }

    private boolean hasOuterRefLiteral(ExpressionNode node, CharSequence outerRefAlias) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.LITERAL) {
                if (matchesOuterRefAlias(node.token, outerRefAlias)) {
                    return true;
                }
            } else {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
            }
            node = node.lhs != null ? node.lhs : (sqlNodeStack.poll());
        }
        return false;
    }

    private boolean hasScheduledLiftCarrier(IQueryModel layer, CharSequence source, IQueryModel scope) {
        for (int i = 0, n = liftCarrierLayers.size(); i < n; i++) {
            if (liftCarrierLayers.getQuick(i) == layer
                    && liftCarrierScopes.getQuick(i) == scope
                    && Chars.equalsIgnoreCase(liftCarrierSources.getQuick(i), source)) {
                return true;
            }
        }
        return false;
    }

    // True when lifting outer-ref columns out of branchTop would cross a sibling SELECT alias:
    // either a later column reads the bare alias of an earlier lifted outer-ref column that
    // liftOuterRefExpressions() removes, or a lifted outer-ref column reads a bare computed or
    // renamed SELECT alias of branchTop. Keeping the outer-ref join lets rewriteSelectClause()
    // resolve sibling projection references with QuestDB's standard precedence and memoization.
    private boolean hasSiblingSelectAliasConflict(IQueryModel branchTop, CharSequence outerRefAlias) {
        final ObjList<QueryColumn> cols = branchTop.getBottomUpColumns();
        final int n = cols.size();
        boolean hasLifted = false;
        liftedOuterRefAliases.clear();
        for (int j = 0; j < n; j++) {
            final QueryColumn col = cols.getQuick(j);
            final ExpressionNode ast = col.getAst();
            if (ast == null) {
                continue;
            }
            if (liftedOuterRefAliases.size() > 0 && readsBareLiteralInSet(ast, liftedOuterRefAliases)) {
                return true;
            }
            if (isLiftableOuterRefColumn(col, outerRefAlias)) {
                hasLifted = true;
                if (col.getAlias() != null) {
                    liftedOuterRefAliases.add(col.getAlias());
                }
            }
        }
        if (!hasLifted) {
            return false;
        }
        siblingAliasIndexes.clear();
        for (int i = 0; i < n; i++) {
            final QueryColumn col = cols.getQuick(i);
            final ExpressionNode ast = col.getAst();
            if (ast == null || ast.isWildcard()) {
                continue;
            }
            final CharSequence alias = col.getAlias();
            if (alias != null
                    && (ast.type != ExpressionNode.LITERAL
                    || !Chars.equalsIgnoreCase(unqualify(ast.token), alias))) {
                final int keyIndex = siblingAliasIndexes.keyIndex(alias);
                siblingAliasIndexes.putAt(keyIndex, alias, keyIndex < 0 ? -2 : i);
            }
        }
        if (siblingAliasIndexes.size() == 0) {
            return false;
        }
        for (int j = 0; j < n; j++) {
            final QueryColumn col = cols.getQuick(j);
            if (!isLiftableOuterRefColumn(col, outerRefAlias)) {
                continue;
            }
            if (readsSiblingSelectAlias(col.getAst(), j, outerRefAlias)) {
                return true;
            }
        }
        return false;
    }

    // True when a model of the LATERAL body reads the designated timestamp of the rows of a join or their
    // order: SAMPLE BY, LATEST ON, a window function, a time-series join, and twap() and sparkline(), which
    // GroupByUtils rejects without ascending designated timestamp order. A RIGHT or FULL join gives its rows
    // no designated timestamp, while the INNER join that reduceLayerOuterJoins() plans instead may give them
    // the timestamp of its master, so a RANGE frame or a time-series join would run where the body as
    // written fails. Such a body keeps its outer joins.
    private boolean hasTimestampDependentModel(IQueryModel model) {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            if (m.getSampleBy() != null || m.getLatestBy().size() > 0 || hasWindowColumns(m)) {
                return true;
            }
            final ObjList<QueryColumn> columns = m.getBottomUpColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                final ExpressionNode ast = columns.getQuick(i).getAst();
                if (hasFunction(ast, "twap") || hasFunction(ast, "sparkline")) {
                    return true;
                }
            }
            if (m.getUnionModel() != null && hasTimestampDependentModel(m.getUnionModel())) {
                return true;
            }
            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                if (joinsRequiringTimestamp[joinModel.getJoinType()] || hasTimestampDependentModel(joinModel.getNestedModel())) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean hasUnliftableUpperWhere(
            IQueryModel branchTop,
            IQueryModel dataSourceLayer,
            CharSequence outerRefAlias
    ) {
        for (IQueryModel current = branchTop; current != null && current != dataSourceLayer; current = current.getNestedModel()) {
            final ExpressionNode where = current.getWhereClause();
            if (where != null
                    && hasOuterRefLiteral(where, outerRefAlias)
                    && (current.getBottomUpColumns().size() > 0 || projectionLayer(branchTop, current) == current)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasUnmappedOuterRefLiteral(
            ExpressionNode node,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.LITERAL) {
                if (matchesOuterRefAlias(node.token, outerRefAlias)
                        && lookupOuterRefAlias(node.token, outerRefAlias, aliasMap) == null) {
                    return true;
                }
            } else {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
            }
            node = node.lhs != null ? node.lhs : (sqlNodeStack.poll());
        }
        return false;
    }

    private boolean hasWindowColumns(IQueryModel model) {
        ObjList<QueryColumn> cols = model.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn col = cols.getQuick(i);
            if (col instanceof WindowExpression) {
                return true;
            }
            if (checkForChildWindowFunctions(sqlNodeStack, col.getAst())) {
                return true;
            }
        }
        return false;
    }

    private boolean isBareGroupByFunc(ExpressionNode node) {
        return node.type == ExpressionNode.FUNCTION
                && node.windowExpression == null
                && functionParser.getFunctionFactoryCache().isGroupBy(node.token);
    }

    private boolean isBareNullOnEmptyAggregate(ExpressionNode node, int layer) {
        if (isBareGroupByFunc(node)) {
            assert !isZeroOnEmptyAggregate(node);
            return true;
        }
        if (node.type != ExpressionNode.LITERAL || node.lateralDepth != 0) {
            return false;
        }
        for (int li = layer + 1, ln = carrierChain.size(); li < ln; li++) {
            QueryColumn definition = findOutputColumn(carrierChain.getQuick(li), node.token);
            if (definition != null) {
                final ExpressionNode defAst = definition.getAst();
                assert defAst != null;
                if (definition instanceof WindowExpression
                        || (!isBareGroupByFunc(defAst) && checkForChildWindowFunctions(sqlNodeStack2, defAst))) {
                    return false;
                }
                return isBareNullOnEmptyAggregate(defAst, li);
            }
        }
        return false;
    }

    private boolean isBareZeroOnEmptyColumn(ExpressionNode node, int layer) {
        if (isZeroOnEmptyAggregate(node)) {
            return true;
        }
        if (node.type != ExpressionNode.LITERAL || node.lateralDepth != 0) {
            return false;
        }
        for (int li = layer + 1, ln = carrierChain.size(); li < ln; li++) {
            QueryColumn definition = findOutputColumn(carrierChain.getQuick(li), node.token);
            if (definition != null && definition.getAst() != null) {
                final ExpressionNode defAst = definition.getAst();
                if (definition instanceof WindowExpression
                        || (!isBareGroupByFunc(defAst) && checkForChildWindowFunctions(sqlNodeStack2, defAst))) {
                    return false;
                }
                return isBareZeroOnEmptyColumn(defAst, li);
            }
        }
        return false;
    }

    private boolean isBaseCompatibleCountMarkerTemplate(QueryColumn template) {
        final CharSequence markerAlias = template.getAlias();
        if (!Chars.startsWith(markerAlias, LATERAL_COUNT_MARKER_PREFIX)) {
            return false;
        }
        CharSequence token = markerAlias;
        boolean isWildcardVisibilityRequired = false;
        for (int i = 0, n = carrierChain.size(); i < n; i++) {
            final IQueryModel layer = carrierChain.getQuick(i);
            final boolean isMarker = Chars.equalsIgnoreCase(token, markerAlias);
            final QueryColumn column = findOutputColumn(layer, token);
            if (column == null) {
                if (!isMarker && isTransparentWildcardProjection(layer)) {
                    isWildcardVisibilityRequired = true;
                    continue;
                }
                return false;
            }
            if (isWildcardVisibilityRequired && !column.isIncludeIntoWildcard()) {
                return false;
            }
            isWildcardVisibilityRequired = false;
            if (isMarker && (!column.isGenerated() || column.isIncludeIntoWildcard())) {
                return false;
            }
            final ExpressionNode ast = column.getAst();
            if (isCountAggregate(ast)) {
                return !isMarker;
            }
            if (ast == null || ast.type != ExpressionNode.LITERAL) {
                return false;
            }
            token = ast.token;
        }
        return false;
    }

    private boolean isBaseCompatibleCountTemplate(QueryColumn template, int outputColumnCount) {
        if (!isSelfCountTemplate(template) || carrierChain.size() == 0) {
            return false;
        }
        final IQueryModel outputModel = carrierChain.getQuick(0);
        final ObjList<QueryColumn> outputColumns = outputModel.getBottomUpColumns();
        final int columnCount = Math.min(outputColumnCount, outputColumns.size());
        for (int i = 0; i < columnCount; i++) {
            final QueryColumn outputColumn = outputColumns.getQuick(i);
            if (Chars.equalsIgnoreCase(outputColumn.getAlias(), template.getAlias())) {
                final ExpressionNode ast = outputColumn.getAst();
                return isCountAggregate(ast)
                        || (ast != null
                        && ast.type == ExpressionNode.LITERAL
                        && resolvesToScalarCount(ast.token, outputModel, 0));
            }
        }
        return isBaseCompatibleCountMarkerTemplate(template);
    }

    private boolean isComplexChain(
            IQueryModel branchTop,
            IQueryModel dataSourceLayer,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        IQueryModel m = branchTop;
        IQueryModel parent = null;
        while (m != null) {
            if (m.getGroupBy().size() > 0
                    || m.getSampleBy() != null
                    || m.isDistinct()
                    || m.getLimitHi() != null || m.getLimitLo() != null
                    || m.getLatestBy().size() > 0
                    || m.getUnionModel() != null
                    || hasAggregateFunctions(m)
                    || hasWindowColumns(m)
                    || (m != dataSourceLayer && m.getJoinModels().size() > 1)) {
                return true;
            }

            if (m != branchTop) {
                final ObjList<QueryColumn> cols = m.getBottomUpColumns();
                for (int i = 0, n = cols.size(); i < n; i++) {
                    final QueryColumn col = cols.getQuick(i);
                    final ExpressionNode ast = col.getAst();
                    if (ast == null) {
                        continue;
                    }
                    // Pass 3 only lifts outer-ref projections from branchTop; any non-carrier column
                    // below branchTop that reads an unmapped outer-ref column would either keep a
                    // dangling __qdb_outer_ref__ reference or be dropped when the outer-ref join is
                    // removed.
                    final boolean isOuterRefCarrier = col.isGenerated()
                            && ast.type == ExpressionNode.LITERAL
                            && col.getAlias() != null
                            && matchesOuterRefAlias(col.getAlias(), outerRefAlias);
                    if (!isOuterRefCarrier && hasUnmappedOuterRefLiteral(ast, outerRefAlias, aliasMap)) {
                        return true;
                    }
                }
            }

            if (m.getOrderBy().size() > 0) {
                for (int i = 0, n = m.getOrderBy().size(); i < n; i++) {
                    final ExpressionNode orderCol = m.getOrderBy().getQuick(i);
                    if (hasUnmappedOuterRefLiteral(orderCol, outerRefAlias, aliasMap)) {
                        return true;
                    }
                    if (parent != null) {
                        final QueryColumn column = parent.getAliasToColumnMap().get(orderCol.token);
                        if (column != null && hasUnmappedOuterRefLiteral(column.getAst(), outerRefAlias, aliasMap)) {
                            return true;
                        }
                    }
                }
            }

            if (m == dataSourceLayer) {
                if (m.getWhereClause() != null
                        && hasUnmappedOuterRefLiteral(m.getWhereClause(), outerRefAlias, aliasMap)) {
                    return true;
                }
                for (int ji = 1, jn = m.getJoinModels().size(); ji < jn; ji++) {
                    IQueryModel bjm = m.getJoinModels().getQuick(ji);
                    if (bjm.getAlias() != null
                            && Chars.equalsIgnoreCase(bjm.getAlias().token, outerRefAlias)) {
                        continue;
                    }
                    ExpressionNode jmCrit = bjm.getJoinCriteria();
                    if (jmCrit != null && hasUnmappedOuterRefLiteral(jmCrit, outerRefAlias, aliasMap)) {
                        return true;
                    }
                }
                break;
            }
            parent = m;
            m = m.getNestedModel();
        }
        return false;
    }

    private boolean isEquatedInLayer(CharSequence a, CharSequence b) {
        final int idA = equatedColumnIds.get(a);
        if (idA < 0) {
            return false;
        }
        final int idB = equatedColumnIds.get(b);
        return idB >= 0 && findEquatedColumnRoot(idA) == findEquatedColumnRoot(idB);
    }

    // See isInAllFilterResolved(): whether the name, met in a filter of the model inside the LATERAL body that
    // outerModel joins at lateralJoinIndex, names a column of a table that the model reads, or a column of a table
    // of the outer query that collectCorrelatedRef() would read it as.
    private boolean isInAllLiteralResolved(CharSequence token, IQueryModel model, IQueryModel outerModel, int lateralJoinIndex) {
        final int dot = Chars.indexOf(token, '.');
        if (dot != Chars.indexOfLastUnquoted(token, '.')) {
            // the check after the rewrite and collectCorrelatedRef() split the name at different dots
            return false;
        }
        if (dot > 0) {
            final int index = model.getModelAliasIndex(token, 0, dot);
            if (index > -1) {
                return isTableColumn(model.getJoinModels().getQuick(index), token, dot + 1);
            }
            final int outerIndex = outerModel.getModelAliasIndex(token, 0, dot);
            return outerIndex > -1
                    && outerIndex < lateralJoinIndex
                    && cannotResolveAliasLocally(token, dot, model)
                    && isTableColumn(outerModel.getJoinModels().getQuick(outerIndex), token, dot + 1);
        }
        if (model.getJoinModels().size() > 1) {
            // a name that several relations of the model may have is checked after the rewrite
            return false;
        }
        if (isTableColumn(model, token, 0)) {
            return true;
        }
        if (canResolveColumn(token, model)) {
            // the model reads the name from something other than a table
            return false;
        }
        for (int i = 0; i < lateralJoinIndex; i++) {
            final IQueryModel outerJoinModel = outerModel.getJoinModels().getQuick(i);
            if (canResolveColumnForOuter(token, outerJoinModel)) {
                // the first relation of the outer query that has the name is the one the rewrite reads it from
                return isTableColumn(outerJoinModel, token, 0);
            }
        }
        return false;
    }

    private boolean isLiftableOuterRefColumn(QueryColumn col, CharSequence outerRefAlias) {
        final ExpressionNode ast = col.getAst();
        return ast != null
                && !(ast.type == ExpressionNode.LITERAL && col.isGenerated())
                && hasOuterRefLiteral(ast, outerRefAlias);
    }

    private boolean isLocalSelectAlias(CharSequence columnName, IQueryModel jm) {
        ObjList<QueryColumn> cols = jm.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn col = cols.getQuick(i);
            if (Chars.equalsIgnoreCase(col.getAlias(), columnName)) {
                ExpressionNode ast = col.getAst();
                if (ast.type != ExpressionNode.LITERAL) {
                    return true;
                }
                return !Chars.equalsIgnoreCase(ast.token, columnName);
            }
        }
        return false;
    }

    private boolean isMainOuterRefJoin(IQueryModel joinModel) {
        for (int i = 0, n = mainOuterRefJoins.size(); i < n; i++) {
            if (mainOuterRefJoins.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    // False only when the filter provably accepts the count column's whole
    // domain, so it can never remove a row and the compensation below it stays
    // sound. Anything the analysis cannot describe answers true and the caller
    // keeps suppressing, which is always safe: suppressing only ever leaves a
    // NULL where a 0 was wanted, never a 0 where a NULL was wanted.
    private boolean isNonTotalFilter(ExpressionNode filter, IQueryModel layer) {
        if (filter == null) {
            return false;
        }
        if (!truthIntervalOf(filter, layer, 0, false)) {
            return true;
        }
        // count() is non-negative, so covering [0, Long.MAX_VALUE] covers the domain
        return truthLo > 0 || truthHi != Long.MAX_VALUE;
    }

    // True when a WHERE conjunct of the layer, or an ON conjunct of an INNER join after the join at position,
    // is false whenever the columns of the models from lo to hi are NULL. Such a conjunct drops every row in
    // which the join at position NULL-extends those models, whatever the joins between them do: they only pair
    // the row with other rows, or NULL-extend it further.
    private boolean isNullExtensionRejected(
            IQueryModel layer,
            int lo,
            int hi,
            int position,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (hasNullRejectingConjunct(layer, layer.getWhereClause(), lo, hi, sqlExecutionContext)) {
            return true;
        }
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        for (int i = position + 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            if (joinModel.getJoinType() == IQueryModel.JOIN_INNER
                    && hasNullRejectingConjunct(layer, joinModel.getJoinCriteria(), lo, hi, sqlExecutionContext)) {
                return true;
            }
        }
        return false;
    }

    // True when the conjunct is false whenever the columns of the models of the layer from lo to hi are NULL,
    // by the rules of SqlOptimiser.isNullRejectingColumnPredicate(), on a column of a table of those models, see
    // getTableColumnType(): < and > with the bare column on one side, whatever the other side reads, as they are
    // false for a NULL operand, and BETWEEN with the bare column as its value, when the column type has NULL;
    // otherwise delegates to SqlOptimiser.isNullRejectingPredicate(), which evaluates the conjunct on the NULL
    // record of the column types and falls back to < > / BETWEEN operand probing only when the whole conjunct
    // could not be evaluated. = <= and >= hold when both operands are NULL, so they qualify only through the
    // NULL record, with a constant other side.
    private boolean isNullRejectingConjunct(
            IQueryModel layer,
            ExpressionNode node,
            int lo,
            int hi,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (node.type == ExpressionNode.OPERATION && node.paramCount == 2
                && (Chars.equals(node.token, '<') || Chars.equals(node.token, '>'))) {
            final int lhsType = getTableColumnType(layer, node.lhs, lo, hi);
            final int rhsType = getTableColumnType(layer, node.rhs, lo, hi);
            if ((lhsType >= 0 && !isTypeWithoutNull(lhsType)
                    && isSafeBareInequalityOther(layer, node.rhs, lhsType, lo, hi, sqlExecutionContext))
                    || (rhsType >= 0 && !isTypeWithoutNull(rhsType)
                    && isSafeBareInequalityOther(layer, node.lhs, rhsType, lo, hi, sqlExecutionContext))) {
                return true;
            }
        } else if (node.type == ExpressionNode.SET_OPERATION && SqlKeywords.isBetweenKeyword(node.token)) {
            // the parser gives BETWEEN its value and both bounds
            assert node.paramCount == 3;
            if (isNullableColumn(layer, node.args.getLast(), lo, hi)) {
                return true;
            }
        }
        return optimiser.isNullRejectingPredicate(
                node,
                layerNullRowColumnTypes.of(layer, lo, hi),
                layerAllColumnTypes.of(layer),
                sqlExecutionContext
        );
    }

    private int getOrAddEquatedColumnId(CharSequence token) {
        final int keyIndex = equatedColumnIds.keyIndex(token);
        if (keyIndex < 0) {
            return equatedColumnIds.valueAt(keyIndex);
        }
        final int id = equatedColumnParents.size();
        equatedColumnIds.putImmutableAt(keyIndex, token, id);
        equatedColumnParents.add(-1);
        return id;
    }

    private int getOuterColumnType(ExpressionNode node) {
        final int depth = node.lateralDepth;
        if (depth <= 0 || depth > outerReductionModels.size()) {
            return -1;
        }
        final IQueryModel outer = outerReductionModels.getQuick(depth - 1);
        final int outerHi = outerReductionJoinIndexes.getQuick(depth - 1) - 1;
        return getTableColumnTypeUncheckedDepth(outer, node, 0, outerHi);
    }

    // Zero-parse fast path for a bare opposite operand of < or > against a bare nullable column of
    // colType in [lo, hi]; compound expressions delegate to optimiser.isNullRejectingPredicate().
    private boolean isSafeBareInequalityOther(
            IQueryModel layer,
            ExpressionNode other,
            int colType,
            int lo,
            int hi,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (other == null) {
            return false;
        }
        if (other.type == ExpressionNode.QUERY) {
            // Scalar sub-query comparisons validate and read the scalar in init() rather than casting per row.
            return true;
        }
        if (other.type == ExpressionNode.CONSTANT) {
            return !(isStringConstantToken(other.token) && isNumericOrLong256ThrowTarget(colType));
        }
        if (other.type == ExpressionNode.BIND_VARIABLE) {
            return !isThrowingInequalityBindVariable(other, colType, sqlExecutionContext);
        }
        if (other.type == ExpressionNode.LITERAL) {
            final int sameType = getTableColumnType(layer, other, lo, hi);
            if (sameType >= 0) {
                return !ColumnType.isChar(sameType);
            }
            final int otherType = other.lateralDepth != 0
                    ? getOuterColumnType(other)
                    : getTableColumnType(layer, other, 0, layer.getJoinModels().size() - 1);
            return otherType >= 0 && !isThrowingInequalityOtherType(colType, otherType);
        }
        return false;
    }

    private boolean isOuterRefCopyWrapper(IQueryModel joinModel) {
        for (int i = 0, n = outerRefCopyWrappers.size(); i < n; i++) {
            if (outerRefCopyWrappers.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    private boolean isPerSideOuterRefJoin(IQueryModel joinModel) {
        for (int i = 0, n = perSideOuterRefJoins.size(); i < n; i++) {
            if (perSideOuterRefJoins.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    // True only for a constant projection with no source, which yields exactly one
    // row by construction. Anything reading a table could be empty or hold many
    // rows, and neither is knowable here.
    private boolean isProvablyOneRowRelation(IQueryModel jm) {
        IQueryModel m = jm;
        int depth = 0;
        while (m != null && depth++ < 16) {
            // a projection cannot change the row count, but any of these can
            if (m.getWhereClause() != null
                    || m.getPostJoinWhereClause() != null
                    || m.getLimitLo() != null
                    || m.getLimitHi() != null
                    || m.getJoinModels().size() > 1
                    || m.getGroupBy().size() > 0
                    || m.getSampleBy() != null
                    || m.getLatestBy().size() > 0
                    || m.getUnionModel() != null
                    || m.isDistinct()) {
                return false;
            }
            final ExpressionNode tableNameExpr = m.getTableNameExpr();
            if (tableNameExpr != null) {
                return isSingleRowGenerator(tableNameExpr);
            }
            final IQueryModel nested = m.getNestedModel();
            if (nested == null) {
                return false;
            }
            m = nested;
        }
        return false;
    }

    // True when a relation of the join layer other than the one that joinModel joins has a column under
    // the bare name, see canResolveColumn()
    private boolean isResolvedByOtherRelation(CharSequence name, IQueryModel joinLayer, IQueryModel joinModel) {
        final ObjList<IQueryModel> joinModels = joinLayer.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            if (jm != joinModel && canResolveColumn(name, jm)) {
                return true;
            }
        }
        return false;
    }

    // True when both names read the same column of the FROM clause scope: of the same relation, which a name
    // without a table alias reads when it alone has a column of that name
    private boolean isSameScopeColumn(CharSequence name, CharSequence source, IQueryModel scope) {
        if (Chars.equalsIgnoreCase(name, source)) {
            return true;
        }
        if (!Chars.equalsIgnoreCase(unqualify(name), unqualify(source))) {
            return false;
        }
        final int relation = scopeRelationIndex(name, scope);
        return relation > -1 && relation == scopeRelationIndex(source, scope);
    }

    // True when a set-operation branch produces a single scalar-aggregate row on empty input
    // (no GROUP BY, no implicit inner grouping key, no SAMPLE BY, no LATEST ON, and not a
    // window join).
    private boolean isScalarAggregateBranch(IQueryModel branch, int depth) {
        IQueryModel m = branch;
        while (m != null) {
            if (m != branch && m.getUnionModel() != null) {
                return false;
            }
            if (m.getSampleBy() != null
                    || m.getFillStride() != null
                    || m.getLatestBy().size() > 0) {
                return false;
            }
            if (hasAggregateFunctions(m)) {
                if (hasNonScalarAggregateInput(m)) {
                    return false;
                }
                final ObjList<QueryColumn> cols = m.getBottomUpColumns();
                for (int i = 0, n = cols.size(); i < n; i++) {
                    final QueryColumn col = cols.getQuick(i);
                    final ExpressionNode ast = col.getAst();
                    if (ast == null || col instanceof WindowExpression) {
                        continue;
                    }
                    if (hasGroupingKeyRef(ast)) {
                        return false;
                    }
                }
                return true;
            }
            if (m.getJoinModels().size() > 1) {
                final IQueryModel base = m.getNestedModel();
                if (base == null || !base.isCorrelatedAtDepth(depth)) {
                    return false;
                }
            }
            m = m.getNestedModel();
        }
        return false;
    }

    private boolean isScalarCountRef(ExpressionNode node, IQueryModel layer) {
        return node != null
                && node.type == ExpressionNode.LITERAL
                && resolvesToScalarCount(node.token, layer, 0);
    }

    private boolean isFullJoinTagSourceOuterRefJoin(IQueryModel joinModel) {
        for (int i = 0, n = fullJoinTagSourceOuterRefJoins.size(); i < n; i++) {
            if (fullJoinTagSourceOuterRefJoins.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    private boolean isTagSourceOuterRefJoin(IQueryModel joinModel) {
        for (int i = 0, n = tagSourceOuterRefJoins.size(); i < n; i++) {
            if (tagSourceOuterRefJoins.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    // True when terminateWithTaggedPrefix() can give the joins of the data source layer up to its last
    // RIGHT, FULL or SPLICE join, at lastNullingJoin, the tag they need: no join there other than an
    // INNER, CROSS, LEFT, RIGHT, FULL, ASOF, LT or UNNEST join reads the outer row, and a SPLICE join
    // reads it neither on its sides nor in its ON clause.
    // isBaseCorrelated says that the layer's own FROM clause is a sub-query that reads the outer row,
    // which then takes a copy as a correlated sub-query of a join does (or self-compensates via
    // buildSelfCompensatedScalarWrapper() when it is a scalar aggregate).
    private boolean isTaggedPrefixApplicable(IQueryModel current, int lastNullingJoin, boolean isBaseCorrelated, int depth) {
        if (lastNullingJoin < 1) {
            return false;
        }
        final ObjList<IQueryModel> joinModels = current.getJoinModels();
        boolean isTagged = isBaseCorrelated;
        for (int j = 1; j <= lastNullingJoin; j++) {
            final IQueryModel jm = joinModels.getQuick(j);
            final IQueryModel nested = jm.getNestedModel();
            final boolean isNestedCorrelated = nested != null && nested.isCorrelatedAtDepth(depth);
            final boolean isOnCorrelated = jm.getJoinCriteria() != null && hasCorrelatedExprAtDepth(jm.getJoinCriteria(), depth);
            final boolean isOuterRowRead = isTagged || isNestedCorrelated || isOnCorrelated;
            switch (jm.getJoinType()) {
                // an ASOF or LT join keeps its master rows with their tag, and the tag of its master
                // rows keys the join to the slave of a correlated sub-query, which reads the outer row
                // from its own copy, see pushDownOuterRefsForJoinBranch()
                case IQueryModel.JOIN_INNER, IQueryModel.JOIN_CROSS, IQueryModel.JOIN_LEFT_OUTER,
                     IQueryModel.JOIN_RIGHT_OUTER, IQueryModel.JOIN_FULL_OUTER,
                     IQueryModel.JOIN_ASOF, IQueryModel.JOIN_LT -> {
                }
                // An UNNEST join emits each of its master rows once per element of its arrays, with
                // the columns of the master row as they are, so its rows keep the tag of their master
                // rows, and terminateWithTaggedPrefix() passes over it. Its arrays read the master
                // row alone: Pass 1 collects no outer column from them, so one that reads the outer
                // row fails to resolve.
                case IQueryModel.JOIN_UNNEST -> {
                }
                case IQueryModel.JOIN_SPLICE -> {
                    // A SPLICE join needs a master and a slave with random access, which no join has,
                    // so the optimiser runs the joins written ahead of it after it, as it runs the copy
                    // that terminateWithTaggedPrefix() joins ahead of them: the join emits the same
                    // rows for every outer row unless its master, its slave or its ON clause reads it.
                    if (isBaseCorrelated || isNestedCorrelated || isOnCorrelated) {
                        return false;
                    }
                    continue;
                }
                default -> {
                    if (isOuterRowRead) {
                        return false;
                    }
                }
            }
            isTagged = isOuterRowRead;
        }
        return true;
    }

    private boolean isTemplateNodeValid(ExpressionNode ast, int layer, int depth, boolean isStrictAllColumns) throws SqlException {
        hasAggregateLeaf = false;
        hasZeroOnEmptyLeaf = false;
        templateNodeBudget = TEMPLATE_NODE_BUDGET;
        if (buildTemplateNode(ast, layer, depth, false) == null) {
            return false;
        }
        return isStrictAllColumns || hasZeroOnEmptyLeaf || !hasAggregateLeaf;
    }

    private boolean joinKeepsSingleRow(IQueryModel layer) {
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            final int joinType = jm.getJoinType();
            if (joinType != IQueryModel.JOIN_CROSS && joinType != IQueryModel.JOIN_INNER) {
                return false;
            }
            if (jm.getJoinCriteria() != null) {
                // a predicate can reject the pairing, so the row is no longer certain
                return false;
            }
            if (!isProvablyOneRowRelation(jm)) {
                return false;
            }
        }
        return true;
    }

    // Returns the placeholder that stands for the name under which the layers of a LATERAL body pass on a
    // column that Pass 3 lifts out of the body, until rewriteSelectClause() settles the name, see
    // exposeLiftedColumn()
    private CharSequence liftBindingToken(int bindingId) {
        characterStore.newEntry();
        characterStore.put(LIFT_BINDING_PREFIX).put(bindingId);
        return characterStore.toImmutable();
    }

    // Lifts the columns of the branch under joinAlias that node, a copy of a conjunct of the criteria
    // of the join to the branch, reads: a column of the outer-ref join of the branch, which the branch
    // passes on under its own name, gives way to the outer column of that join, and a column of the
    // projection of the branch that reads the outer-ref join gives way to its lift, see
    // liftExpression(). The conjunct then reads the outer row itself, as the branch no longer does.
    private ExpressionNode liftBranchColumnRefs(
            ExpressionNode node,
            IQueryModel branchTop,
            IQueryModel joinLayer,
            IQueryModel joinModel,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            CharSequence joinAlias
    ) throws SqlException {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final CharSequence column = branchColumnName(node.token, joinAlias, joinLayer, joinModel);
            if (column == null) {
                return node;
            }
            final ExpressionNode original = findOriginalOuterRef(column, outerRefCols);
            if (original != null) {
                return ExpressionNode.deepClone(expressionNodePool, original);
            }
            final QueryColumn projected = branchTop.getAliasToColumnMap().get(column);
            if (projected != null && hasOuterRefLiteral(projected.getAst(), outerRefAlias)) {
                return liftExpression(projected.getAst(), outerRefAlias, outerRefCols, joinAlias, branchTop, null);
            }
            return node;
        }
        node.lhs = liftBranchColumnRefs(node.lhs, branchTop, joinLayer, joinModel, outerRefAlias, outerRefCols, joinAlias);
        node.rhs = liftBranchColumnRefs(node.rhs, branchTop, joinLayer, joinModel, outerRefAlias, outerRefCols, joinAlias);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            node.args.setQuick(i, liftBranchColumnRefs(node.args.getQuick(i), branchTop, joinLayer, joinModel, outerRefAlias, outerRefCols, joinAlias));
        }
        return node;
    }

    private ExpressionNode liftExpression(
            ExpressionNode node,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            CharSequence lateralAlias,
            IQueryModel branchTop,
            IQueryModel dataSourceLayer
    ) throws SqlException {
        if (node == null) {
            return null;
        }

        ExpressionNode rootResult = liftLeaf(node, outerRefAlias, outerRefCols, lateralAlias, branchTop, dataSourceLayer);
        if (rootResult != null) {
            return rootResult;
        }

        // a deep copy keeps what a copy of the token alone loses, such as the model of a sub-query
        final ExpressionNode copy = ExpressionNode.deepClone(expressionNodePool, node);
        sqlNodeStack.clear();
        sqlNodeStack.push(copy);
        while (!sqlNodeStack.isEmpty()) {
            final ExpressionNode current = sqlNodeStack.pop();
            if (current.lhs != null) {
                final ExpressionNode lifted = liftLeaf(current.lhs, outerRefAlias, outerRefCols, lateralAlias, branchTop, dataSourceLayer);
                if (lifted != null) {
                    current.lhs = lifted;
                } else {
                    sqlNodeStack.push(current.lhs);
                }
            }
            if (current.rhs != null) {
                final ExpressionNode lifted = liftLeaf(current.rhs, outerRefAlias, outerRefCols, lateralAlias, branchTop, dataSourceLayer);
                if (lifted != null) {
                    current.rhs = lifted;
                } else {
                    sqlNodeStack.push(current.rhs);
                }
            }
            for (int i = 0, n = current.args.size(); i < n; i++) {
                final ExpressionNode arg = current.args.getQuick(i);
                final ExpressionNode lifted = liftLeaf(arg, outerRefAlias, outerRefCols, lateralAlias, branchTop, dataSourceLayer);
                if (lifted != null) {
                    current.args.setQuick(i, lifted);
                } else {
                    sqlNodeStack.push(arg);
                }
            }
        }
        return copy;
    }

    // Lifts the criteria of the join to a branch whose outer-ref join Pass 3 removes, see
    // liftBranchColumnRefs(), and returns the conjuncts that still decide which rows the join pairs.
    // A conjunct that the lift turns into an equality of a column with itself aligns the outer-ref join
    // with the outer row, which the removal makes redundant, and a constant TRUE holds anyway; every
    // other conjunct, such as a condition of the ON clause as written, stays.
    private ExpressionNode liftJoinCriteria(
            IQueryModel joinLayer,
            IQueryModel joinModel,
            IQueryModel branchTop,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            CharSequence joinAlias
    ) throws SqlException {
        // SqlOptimiser.resolveJoinColumns() names every join model
        assert joinAlias != null;
        splitAndPredicates(joinModel.getJoinCriteria(), joinCriteriaConjuncts);
        ExpressionNode lifted = null;
        for (int i = 0, n = joinCriteriaConjuncts.size(); i < n; i++) {
            final ExpressionNode conjunct = liftBranchColumnRefs(
                    ExpressionNode.deepClone(expressionNodePool, joinCriteriaConjuncts.getQuick(i)),
                    branchTop,
                    joinLayer,
                    joinModel,
                    outerRefAlias,
                    outerRefCols,
                    joinAlias
            );
            if (isTrivialJoinCondition(conjunct) || isSelfEquality(conjunct)) {
                continue;
            }
            lifted = lifted == null ? conjunct : createBinaryOp("and", lifted, conjunct);
        }
        return lifted;
    }

    // Returns transformed node if node is a LITERAL (leaf), null if non-leaf.
    private ExpressionNode liftLeaf(
            ExpressionNode node,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            CharSequence lateralAlias,
            IQueryModel branchTop,
            IQueryModel dataSourceLayer
    ) throws SqlException {
        if (node.type != ExpressionNode.LITERAL) {
            return null;
        }
        if (matchesOuterRefAlias(node.token, outerRefAlias)
                && node.token.length() > outerRefAlias.length()) {
            ExpressionNode original = findOriginalOuterRef(node.token, outerRefCols);
            return ExpressionNode.deepClone(expressionNodePool, original != null ? original : node);
        }
        // The column reads the FROM clause of the data source layer, or of branchTop when there is none,
        // under the name the body gives it there, table alias included: two relations of that FROM clause
        // can have a column of that name. The layers up to branchTop pass the column on, and the binding
        // placeholder stands for the name under which branchTop does, which rewriteSelectClause() settles.
        final IQueryModel scope = dataSourceLayer != null ? dataSourceLayer : branchTop.getNestedModel();
        // the parser puts a projection over every FROM clause
        assert projectionLayer(branchTop, scope).getBottomUpColumns().size() > 0;
        final int bindingId = newLiftBinding(node.token, scope);
        exposeLiftedColumn(branchTop, node.token, scope, bindingId, node.position);
        CharSequence qualified = qualifyWithAlias(lateralAlias, liftBindingToken(bindingId));
        return expressionNodePool.next().of(
                ExpressionNode.LITERAL, qualified, node.precedence, node.position
        );
    }

    private ExpressionNode liftNonTotalFilters(IQueryModel model) {
        ExpressionNode lifted = null;
        IQueryModel current = model;
        int guard = 0;
        while (current != null && guard++ < 64) {
            if (hasAggregateFunctions(current)) {
                // at and below the aggregate a filter constrains the counted input
                // rather than the aggregate row - including the correlation
                // predicate itself, which must never be lifted
                break;
            }
            final ExpressionNode where = current.getWhereClause();
            if (isNonTotalFilter(where, current)) {
                final ExpressionNode templated = cloneWithCountPlaceholder(where, current);
                lifted = lifted == null ? templated : createBinaryOp("and", lifted, templated);
                current.setWhereClause(null);
            }
            current = current.getNestedModel();
        }
        return lifted;
    }

    private void liftOuterRefExpressions(
            IQueryModel branchTop,
            IQueryModel selectModel,
            IQueryModel joinLayer,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            CharSequence lateralAlias
    ) throws SqlException {
        ObjList<QueryColumn> innerCols = branchTop.getBottomUpColumns();
        boolean isOuterWildcard = isWildcard(selectModel.getBottomUpColumns());
        for (int j = innerCols.size() - 1; j >= 0; j--) {
            QueryColumn col = innerCols.getQuick(j);
            if (!isLiftableOuterRefColumn(col, outerRefAlias)) {
                continue;
            }
            ExpressionNode lifted = liftExpression(col.getAst(), outerRefAlias, outerRefCols, lateralAlias, branchTop, null);

            if (isOuterWildcard) {
                selectModel.addBottomUpColumnIfNotExists(
                        queryColumnPool.next().of(col.getAlias(), lifted)
                );
            } else if (lateralAlias != null) {
                CharSequence qualifiedRef = qualifyWithAlias(lateralAlias, col.getAlias());
                replaceColumnRefInModel(selectModel, qualifiedRef, lifted);
                if (joinLayer != null && joinLayer != selectModel) {
                    ExpressionNode aliasRef = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, col.getAlias(), 0, 0
                    );
                    replaceColumnRefInModel(joinLayer, qualifiedRef, aliasRef);
                }
            }
            branchTop.removeColumn(j);
        }
    }

    private CharSequence lookupOuterRefAlias(
            CharSequence token,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        CharSequence result = aliasMap.get(token);
        if (result != null) {
            return result;
        }
        int dot = Chars.indexOf(token, '.');
        if (dot > 0 && matchesOuterRefAlias(token, outerRefAlias)) {
            return aliasMap.get(token, dot + 1, token.length());
        }
        return null;
    }

    // Registers a column that Pass 3 lifts out of a LATERAL body: the column source as the body reads it in
    // the FROM clause scope. Returns the binding for liftBindingToken().
    private int newLiftBinding(CharSequence source, IQueryModel scope) {
        liftBindingScopes.add(scope);
        liftBindingSources.add(source);
        return liftBindingSources.size() - 1;
    }

    private CharSequence outerColSuffix(CharSequence outerKey) {
        if (outerColSuffix.size() > 0) {
            final CharSequence suffix = outerColSuffix.get(outerKey);
            if (suffix != null) {
                return suffix;
            }
        }
        return unqualify(outerKey);
    }

    // Returns the join-model index at which terminateHere() inserts the outer-ref join.
    // A RIGHT or FULL OUTER join emits each unmatched slave row once, with NULL master
    // columns. When the outer-ref join runs before it, those rows carry a NULL outer-ref
    // key and the lateral join drops them, whereas per-outer-row semantics repeat them
    // for every outer row. terminateWithTaggedPrefix() terminates a layer in which a join
    // up to its last RIGHT/FULL join reads the outer row, unless isTaggedPrefixApplicable()
    // rejects the layer, so this method places the outer-ref join right after that join,
    // and the whole join prefix repeats per outer row. A correlated sub-query branch reads
    // a clone of the outer-ref source, and a level with such a branch keeps the outer-ref
    // join at index 1.
    private int outerRefInsertPos(IQueryModel current, int depth) {
        final ObjList<IQueryModel> joinModels = current.getJoinModels();
        int lastRightOrFullJoinIndex = 0;
        boolean hasCorrelatedBranch = false;
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            if (jm.getNestedModel() != null && jm.getNestedModel().isCorrelatedAtDepth(depth)) {
                hasCorrelatedBranch = true;
            }
            if (isRightOrFullJoin(jm.getJoinType())) {
                lastRightOrFullJoinIndex = i;
            }
        }
        return hasCorrelatedBranch ? 1 : lastRightOrFullJoinIndex + 1;
    }

    private void processWildcardSources(int layer, int depth, boolean isStrictAllColumns) throws SqlException {
        int sourceLayer = layer + 1;
        if (sourceLayer >= carrierChain.size()) {
            return;
        }
        ObjList<QueryColumn> sources = carrierChain.getQuick(sourceLayer).getBottomUpColumns();
        boolean hasProcessedWildcardSources = false;
        for (int j = 0, m = sources.size(); j < m; j++) {
            QueryColumn source = sources.getQuick(j);
            ExpressionNode ast = source.getAst();
            if (ast == null || !source.isIncludeIntoWildcard()) {
                continue;
            }
            if (ast.isWildcard()) {
                if (!hasProcessedWildcardSources) {
                    processWildcardSources(sourceLayer, depth, isStrictAllColumns);
                    hasProcessedWildcardSources = true;
                }
                continue;
            }
            if (source instanceof WindowExpression
                    || (!isBareGroupByFunc(ast) && checkForChildWindowFunctions(sqlNodeStack2, ast))) {
                if (isStrictAllColumns) {
                    hasSkippedCountTemplate = true;
                }
                continue;
            }
            if (findCountMarker(sourceLayer, source.getAlias()) != null) {
                continue;
            }
            if (isBareZeroOnEmptyColumn(ast, sourceLayer)) {
                addSelfCountTemplate(addCountMarker(sourceLayer, source.getAlias(), ast.position), ast.position);
                continue;
            }
            if (isBareGroupByFunc(ast)) {
                continue;
            }
            if (isStrictAllColumns && isBareNullOnEmptyAggregate(ast, sourceLayer)) {
                continue;
            }
            if (isTemplateNodeValid(ast, sourceLayer, depth, isStrictAllColumns)) {
                templateNodeBudget = TEMPLATE_NODE_BUDGET;
                ExpressionNode template = buildTemplateNode(ast, sourceLayer, depth, true);
                assert template != null;
                templateBuffer.add(queryColumnPool.next().of(addCountMarker(sourceLayer, source.getAlias(), ast.position), template));
            } else if (isStrictAllColumns) {
                hasSkippedCountTemplate = true;
            }
        }
    }

    // Walks the lateral subquery's nestedModel chain top-down, at each layer:
    //   1. compensateLimit — convert LIMIT to row_number() window
    //   2. add groupingCols to SELECT
    //   3. compensate operators (SAMPLE BY / GROUP BY / window / DISTINCT / LATEST BY)
    //   4. rewrite correlated refs (o.id → __qdb_outer_ref__0_id)
    //   5. descend or terminate:
    //      - no joins: recurse into nestedModel or terminateHere
    //      - has joins: recurse main chain (ji==0), delegate each correlated join
    //        branch (ji>0) to pushDownOuterRefsForJoinBranch
    private void pushDownOuterRefs(
            IQueryModel parent,
            IQueryModel current,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            boolean isLeftJoin,
            IQueryModel outerRefJoinModel,
            IQueryModel lateralJoinModel,
            int depth
    ) throws SqlException {
        if (parent == null) {
            groupingCols.clear();
            ObjList<CharSequence> mapKeys = outerToInnerAlias.keys();
            for (int ki = 0, kn = mapKeys.size(); ki < kn; ki++) {
                CharSequence key = mapKeys.getQuick(ki);
                if (key != null) {
                    CharSequence value = outerToInnerAlias.get(key);
                    if (value != null) {
                        groupingCols.add(expressionNodePool.next().of(
                                ExpressionNode.LITERAL, value, 0, 0
                        ));
                    }
                }
            }
        }

        if (current.getUnionModel() != null) {
            decorrelateSetOp(parent, current, outerToInnerAlias, outerRefJoinModel, lateralJoinModel, depth);
            return;
        }

        byte terminate;
        IQueryModel nestModel = current.getNestedModel();

        if (!current.isCorrelatedAtDepth(depth)) {
            terminate = TERMINATE_SKIP;
        } else if (nestModel == null) {
            terminate = TERMINATE_HERE;
        } else if (nestModel.isCorrelatedAtDepth(depth)) {
            terminate = TERMINATE_DESCEND;
        } else {
            terminate = TERMINATE_HERE;
            if (current.isOwnCorrelatedAtDepth(depth, CORRELATED_PROJECTION)) {
                terminate = TERMINATE_AT_NESTED;
            }
        }

        if (terminate == TERMINATE_SKIP) {
            terminateHere(current, outerRefJoinModel, outerToInnerAlias, depth);
            return;
        }

        // 1. LIMIT compensation
        if (current.getLimitHi() != null || current.getLimitLo() != null) {
            IQueryModel wrapper = compensateLimit(current, outerToInnerAlias, depth);
            if (wrapper != current) {
                if (parent != null) {
                    parent.setNestedModel(wrapper);
                } else {
                    lateralJoinModel.setNestedModel(wrapper);
                }
                for (int j = 0, m = groupingCols.size(); j < m; j++) {
                    ExpressionNode gcol = groupingCols.getQuick(j);
                    ensureColumnInSelect(wrapper, gcol, gcol.token);
                }
            }
        }

        // 2. Add groupingCols to current layer SELECT
        if (current.getBottomUpColumns().size() > 0) {
            for (int j = 0, m = groupingCols.size(); j < m; j++) {
                ExpressionNode gcol = groupingCols.getQuick(j);
                ensureColumnInSelect(current, gcol, gcol.token);
            }
        }

        // 3. Compensate current layer operators
        boolean hasGroupBy = current.getGroupBy().size() > 0;
        boolean hasAggregates = hasAggregateFunctions(current);
        if (current.getSampleBy() != null) {
            compensateSampleBy(current);
        } else if (hasGroupBy || hasAggregates) {
            compensateAggregate(current);
        }
        if (current.getSampleBy() != null || hasGroupBy || hasAggregates) {
            // deeper layers feed this aggregation: their LIMITs cap its input and
            // cannot drop the aggregate row, so they stay out of the guard
            scalarCountGuardDisarmed = true;
        }
        if (hasWindowColumns(current)) {
            compensateWindow(current, outerRefJoinModel.getAlias().token);
        }
        if (current.isDistinct()) {
            compensateDistinct(current);
        }
        if (current.getLatestBy().size() > 0) {
            IQueryModel latestByWrapper = compensateLatestBy(current, parent, outerToInnerAlias, depth);
            if (latestByWrapper != current) {
                if (parent != null) {
                    parent.setNestedModel(latestByWrapper);
                } else {
                    lateralJoinModel.setNestedModel(latestByWrapper);
                }
            }
        }

        // 4. Rewrite current layer correlated references
        rewriteSelectExpressions(current, outerToInnerAlias, depth);
        rewriteExpressionList(current.getOrderBy(), outerToInnerAlias, depth);
        rewriteExpressionList(current.getGroupBy(), outerToInnerAlias, depth);
        if (current.getSampleBy() != null
                && current.isOwnCorrelatedAtDepth(depth, CORRELATED_SAMPLE_BY)) {
            current.setSampleBy(
                    rewriteOuterRefs(current.getSampleBy(), outerToInnerAlias, depth));
        }
        ObjList<ExpressionNode> latestBy = current.getLatestBy();
        for (int li = 0, ln = latestBy.size(); li < ln; li++) {
            ExpressionNode lb = latestBy.getQuick(li);
            if (hasCorrelatedExprAtDepth(lb, depth)) {
                latestBy.setQuick(li,
                        rewriteOuterRefs(lb, outerToInnerAlias, depth));
            }
        }

        if (current.getWhereClause() != null
                && current.isOwnCorrelatedAtDepth(depth, CORRELATED_WHERE)) {
            current.setWhereClause(
                    rewriteOuterRefs(current.getWhereClause(), outerToInnerAlias, depth));
        }

        // 5. Descend or terminate: handle main chain and join branches
        boolean hasJoins = current.getJoinModels().size() > 1;
        if (!hasJoins) {
            switch (terminate) {
                case TERMINATE_HERE -> terminateHere(current, outerRefJoinModel, outerToInnerAlias, depth);
                case TERMINATE_AT_NESTED -> terminateHere(nestModel, outerRefJoinModel, outerToInnerAlias, depth);
                case TERMINATE_DESCEND -> pushDownOuterRefs(
                        current, nestModel, outerToInnerAlias, isLeftJoin,
                        outerRefJoinModel, lateralJoinModel, depth
                );
            }
        } else if ((terminate == TERMINATE_HERE || terminate == TERMINATE_DESCEND)
                && isTaggedPrefixApplicable(current, lastMasterNullingJoin(current.getJoinModels()), terminate == TERMINATE_DESCEND, depth)) {
            final int outerRefIndex = terminateWithTaggedPrefix(
                    current, outerRefJoinModel, outerToInnerAlias, isLeftJoin, lateralJoinModel.getNestedModel(),
                    terminate == TERMINATE_DESCEND, depth
            );
            // the joins after the outer-ref join read its columns, as with terminateHere()
            for (int ji = outerRefIndex + 1, jn = current.getJoinModels().size(); ji < jn; ji++) {
                final IQueryModel jm = current.getJoinModels().getQuick(ji);
                pushDownOuterRefsForJoinBranch(
                        current, jm, jm.getNestedModel(), outerToInnerAlias, isLeftJoin,
                        lateralJoinModel.getNestedModel(), outerRefJoinModel, null, false, depth
                );
            }
        } else {
            for (int ji = 0, jn = current.getJoinModels().size(); ji < jn; ji++) {
                IQueryModel jm = current.getJoinModels().getQuick(ji);
                IQueryModel jmNested = ji == 0 ? current.getNestedModel() : jm.getNestedModel();
                if (ji == 0) {
                    switch (terminate) {
                        case TERMINATE_HERE -> {
                            terminateHere(current, outerRefJoinModel, outerToInnerAlias, depth);
                            jn = current.getJoinModels().size();
                        }
                        case TERMINATE_AT_NESTED ->
                                terminateHere(nestModel, outerRefJoinModel, outerToInnerAlias, depth);
                        case TERMINATE_DESCEND -> pushDownOuterRefs(
                                current, nestModel, outerToInnerAlias, isLeftJoin,
                                outerRefJoinModel, lateralJoinModel, depth
                        );
                    }
                } else if (jm != outerRefJoinModel) {
                    // terminateHere() may insert the outer-ref join at any index, so the
                    // loop skips it by identity
                    pushDownOuterRefsForJoinBranch(
                            current, jm, jmNested, outerToInnerAlias, isLeftJoin,
                            lateralJoinModel.getNestedModel(), outerRefJoinModel, null, false, depth
                    );
                }
            }
        }
    }

    // Handles a single join branch (ji > 0) inside the lateral subquery.
    //
    // 1. Correlated ON is always rewritten in place using main chain aliases.
    //    Main delim is at the join level, visible from ON.
    //
    // 2. Table-model branches (jmNested == null): return after ON rewrite.
    //
    // 3. Subquery branches with non-correlated nested model: return after ON
    //    rewrite. No clone needed — no nested compensation required.
    //
    // 4. Subquery branches with correlated nested model: create cloned
    //    __qdb_outer_ref__, push inside for compensation, build alignment
    //    criteria (clone_col = main_col) appended to branch ON.
    //
    // hasCorrelatedCriteria is false when extractCorrelatedFromInnerJoins
    // already handled ON (terminate=1); true at levels above terminateHere.
    //
    // terminateWithTaggedPrefix() passes alignTo, the tag of the rows the branch joins, for the
    // branches it joins ahead of the outer-ref join. The alignment criteria then equate the clone's
    // columns with that tag, none when it is empty, and the caller rewrites a correlated ON itself.
    // The method leaves the clone's columns, as the branch projects them, in branchTag (and its
    // presence marker, when needsMarker is true, in branchMarker).
    private void pushDownOuterRefsForJoinBranch(
            IQueryModel current,
            IQueryModel jm,
            IQueryModel jmNested,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            boolean isLeftJoin,
            IQueryModel localCountModel,
            IQueryModel outerRefJoinModel,
            TaggedPrefix alignTo,
            boolean isFullJoinTagSource,
            int depth
    ) throws SqlException {
        branchTag.clear();
        final int originalJoinType = jm.getJoinType();
        final boolean isTrivialOnCondition = isTrivialJoinCondition(jm.getJoinCriteria());
        boolean hasCorrelatedCriteria = alignTo == null
                && jm.getJoinCriteria() != null
                && hasCorrelatedExprAtDepth(jm.getJoinCriteria(), depth);
        if (hasCorrelatedCriteria) {
            jm.setJoinCriteria(rewriteOuterRefs(jm.getJoinCriteria(), outerToInnerAlias, depth));
        }

        if (jmNested == null || !jmNested.isCorrelatedAtDepth(depth)) {
            return;
        }

        int scalarBodyKind = scalarAggregateBodyKind(jmNested, false);
        final boolean isSelfCompensated = scalarBodyKind != SCALAR_BODY_NONE
                && (alignTo != null || hasMasterNullingJoinAtOrAfter(current, jm));
        int templateBase = templateBuffer.size();
        if (scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY) {
            final int outputColumnCount = buildCountTemplates(jmNested, depth);
            if (!isSelfCompensated) {
                retainBaseCompatibleBranchCountTemplates(
                        isLeftJoin, isTrivialOnCondition, templateBase, outputColumnCount
                );
                rewriteTemplateOuterRefs(templateBuffer, templateBase, outerToInnerAlias, depth);
            }
        }

        IQueryModel clonedOuterRef = cloneOuterRef(outerRefJoinModel);
        CharSequence cloneAlias = clonedOuterRef.getAlias().token;
        int aliasSaveBase = saveAndRemapOuterToInnerAlias(cloneAlias);
        if (alignTo != null && !isSelfCompensated) {
            tagSourceOuterRefJoins.add(clonedOuterRef);
            if (isFullJoinTagSource) {
                fullJoinTagSourceOuterRefJoins.add(clonedOuterRef);
            }
        }

        // Branch-local guard scope: consumed below onto the owning join level; the
        // caller's guard state must be restored, or this branch's guard would leak
        // onto the outer model (and a leftover blocker would spuriously reject valid
        // queries)
        final ExpressionNode savedScalarCountGuard = scalarCountGuard;
        final ExpressionNode savedScalarCountGuardBlocker = scalarCountGuardBlocker;
        final boolean savedScalarCountGuardDisarmed = scalarCountGuardDisarmed;
        scalarCountGuard = null;
        scalarCountGuardBlocker = null;
        scalarCountGuardDisarmed = false;
        pushDownOuterRefs(
                null, jmNested, outerToInnerAlias, isLeftJoin,
                clonedOuterRef, jm, depth
        );
        if (isSelfCompensated) {
            // jm == current occurs only when terminateWithTaggedPrefix() routes a correlated
            // scalar-aggregate FROM sub-query here with alignTo != null.
            assert jm != current || alignTo != null;
            final ExpressionNode branchGuard = scalarCountGuard;
            if (scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY && templateBuffer.size() > templateBase) {
                rejectCorrelatedScalarCountLimit();
            }
            scalarCountGuard = savedScalarCountGuard;
            scalarCountGuardBlocker = savedScalarCountGuardBlocker;
            scalarCountGuardDisarmed = savedScalarCountGuardDisarmed;

            final IQueryModel sInnerTop = jm.getNestedModel();
            final CharSequence jmAlias = jm.getAlias() != null ? jm.getAlias().token : null;
            final IQueryModel driverCopy = cloneOuterRef(outerRefJoinModel);
            final CharSequence driverAlias = driverCopy.getAlias().token;
            final CharacterStoreEntry innerAliasEntry = characterStore.newEntry();
            innerAliasEntry.put(RELATION_ALIAS_PREFIX).put(outerRefId++);
            final ExpressionNode sInnerAlias = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, innerAliasEntry.toImmutable(), 0, jm.getModelPosition()
            );

            ExpressionNode sInnerCriteria = null;
            tagAliasMap.clear();
            final ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
            for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
                final CharSequence key = oKeys.getQuick(ok);
                if (key == null) {
                    continue;
                }
                final CharSequence cloneColAlias = outerToInnerAlias.get(key);
                final ExpressionNode cloneColNode = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, cloneColAlias, 0, 0
                );
                final CharSequence subAlias = ensureColumnInSelect(sInnerTop, cloneColNode, cloneColAlias);
                final CharSequence driverColName = cloneColumnName(driverAlias, key);
                final CharSequence qualifiedDriverCol = qualifyWithAlias(driverAlias, driverColName);
                tagAliasMap.put(key, qualifiedDriverCol);

                final ExpressionNode eq = createBinaryOp(
                        "=",
                        expressionNodePool.next().of(
                                ExpressionNode.LITERAL,
                                qualifyWithAlias(sInnerAlias.token, subAlias),
                                0,
                                0
                        ),
                        expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedDriverCol, 0, 0)
                );
                sInnerCriteria = sInnerCriteria == null ? eq : createBinaryOp("and", sInnerCriteria, eq);
            }

            // the nested push-down above may have left the tag of a deeper branch here
            branchTag.clear();
            final IQueryModel wrapper = buildSelfCompensatedScalarWrapper(
                    sInnerTop,
                    driverCopy,
                    sInnerAlias,
                    sInnerCriteria,
                    outerToInnerAlias,
                    false,
                    templateBase,
                    branchGuard,
                    null,
                    depth,
                    jm.getModelPosition()
            );
            jm.setNestedModel(wrapper);
            jm.setNestedModelIsSubQuery(true);
            if (jm != current) {
                outerRefCopyWrappers.add(jm);
            }

            ExpressionNode alignCriteria = isTrivialOnCondition
                    && (originalJoinType == IQueryModel.JOIN_CROSS
                    || originalJoinType == IQueryModel.JOIN_INNER)
                    ? null
                    : jm.getJoinCriteria();
            int savedIdx = aliasSaveBase;
            for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
                final CharSequence key = oKeys.getQuick(ok);
                if (key == null) {
                    continue;
                }
                final CharSequence driverColName = cloneColumnName(driverAlias, key);
                final CharSequence qualifiedDriverCol = qualifyWithAlias(jmAlias, driverColName);
                branchTag.add(expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedDriverCol, 0, 0));
                if (alignTo == null) {
                    final CharSequence mainColAlias = outerAliasSaveStack.getQuick(savedIdx);
                    final ExpressionNode mainColNode = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, mainColAlias, 0, 0
                    );
                    final CharSequence mainAlias = ensureColumnInSelect(current, mainColNode, mainColAlias);
                    final ExpressionNode eq = createBinaryOp(
                            "=",
                            expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedDriverCol, 0, 0),
                            expressionNodePool.next().of(ExpressionNode.LITERAL, mainAlias, 0, 0)
                    );
                    alignCriteria = alignCriteria == null ? eq : createBinaryOp("and", alignCriteria, eq);
                }
                savedIdx++;
            }
            if (alignTo != null) {
                final ExpressionNode tagAlign = alignToTaggedPrefix(branchTag, alignTo);
                if (tagAlign != null) {
                    alignCriteria = alignCriteria == null ? tagAlign : createBinaryOp("and", alignCriteria, tagAlign);
                }
            }
            if (jm != current) {
                jm.setJoinCriteria(alignCriteria);
                if (jm.getJoinType() == IQueryModel.JOIN_CROSS && alignCriteria != null) {
                    jm.setJoinType(IQueryModel.JOIN_INNER);
                } else if (jm.getJoinType() == IQueryModel.JOIN_INNER && alignCriteria == null) {
                    jm.setJoinType(IQueryModel.JOIN_CROSS);
                }
            }

            restoreOuterToInnerAlias(aliasSaveBase);
            return;
        }
        final boolean isPromotedScalarBody = scalarBodyKind != SCALAR_BODY_NONE
                && (originalJoinType == IQueryModel.JOIN_LEFT_OUTER
                || isTrivialOnCondition
                || (isLeftJoin
                && scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY
                && templateBuffer.size() > templateBase));
        if (isPromotedScalarBody) {
            promoteToLeftOuterJoin(jm);
        }
        if (isPromotedScalarBody
                && scalarBodyKind == SCALAR_BODY_ZERO_ON_EMPTY
                && templateBuffer.size() > templateBase) {
            rejectCorrelatedScalarCountLimit();
            localCountModel.setLateralCountCoalesceRequired(true);
            localCountModel.setLateralCountCoalesceGuard(scalarCountGuard);
            transferCountTemplates(localCountModel, jm.getAlias(), templateBase);
        } else {
            templateBuffer.setPos(templateBase);
        }
        scalarCountGuard = savedScalarCountGuard;
        scalarCountGuardBlocker = savedScalarCountGuardBlocker;
        scalarCountGuardDisarmed = savedScalarCountGuardDisarmed;

        ExpressionNode alignCriteria = isPromotedScalarBody
                && isTrivialOnCondition
                && (originalJoinType == IQueryModel.JOIN_CROSS
                || originalJoinType == IQueryModel.JOIN_INNER)
                ? null
                : jm.getJoinCriteria();
        IQueryModel jmTop = jm.getNestedModel();
        CharSequence jmAlias = jm.getAlias() != null ? jm.getAlias().token : null;
        ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
        int savedIdx = aliasSaveBase;
        // the nested push-down above may have left the tag of a deeper branch here
        branchTag.clear();
        for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
            CharSequence key = oKeys.getQuick(ok);
            if (key == null) {
                continue;
            }

            CharSequence cloneColAlias = outerToInnerAlias.get(key);
            CharSequence mainColAlias = outerAliasSaveStack.getQuick(savedIdx);

            ExpressionNode cloneColNode = expressionNodePool.next().of(
                    ExpressionNode.LITERAL, cloneColAlias, 0, 0
            );
            // jm is the layer itself when its FROM clause is the sub-query, see terminateWithTaggedPrefix()
            CharSequence subAlias = jm == current
                    ? ensureBaseTagColumn(jmTop, cloneColNode, cloneColAlias)
                    : ensureColumnInSelect(jmTop, cloneColNode, cloneColAlias);
            CharSequence qualifiedSubCol = qualifyWithAlias(jmAlias, subAlias);
            branchTag.add(expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedSubCol, 0, 0));
            if (alignTo == null) {
                ExpressionNode mainColNode = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, mainColAlias, 0, 0
                );
                CharSequence mainAlias = ensureColumnInSelect(current, mainColNode, mainColAlias);
                ExpressionNode mainRef = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, mainAlias, 0, 0
                );
                ExpressionNode subRef = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, qualifiedSubCol, 0, 0
                );
                ExpressionNode eq = createBinaryOp("=", subRef, mainRef);
                alignCriteria = alignCriteria == null ? eq : createBinaryOp("and", alignCriteria, eq);
            }
            savedIdx++;
        }
        excludeGeneratedColumnsFromWildcard(jmTop);
        jmTop.setOuterRefWildcardExcluded(true);
        if (alignTo != null) {
            final ExpressionNode tagAlign = alignToTaggedPrefix(branchTag, alignTo);
            if (tagAlign != null) {
                alignCriteria = alignCriteria == null ? tagAlign : createBinaryOp("and", alignCriteria, tagAlign);
            }
        }
        jm.setJoinCriteria(alignCriteria);
        if (jm.getJoinType() == IQueryModel.JOIN_CROSS && alignCriteria != null) {
            jm.setJoinType(IQueryModel.JOIN_INNER);
        }

        restoreOuterToInnerAlias(aliasSaveBase);
    }

    private CharSequence pushDownPerSidePush(
            IQueryModel topInner,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            IQueryModel outerRefJoinModel,
            boolean isLeftJoin,
            int depth
    ) throws SqlException {
        IQueryModel terminateLevel = topInner;
        while (terminateLevel != null) {
            IQueryModel nested = terminateLevel.getNestedModel();
            if (nested == null || !nested.isCorrelatedAtDepth(depth)) {
                break;
            }
            terminateLevel = nested;
        }
        assert terminateLevel != null;

        IQueryModel scalarCountDriver = null;
        IQueryModel scalarCountBodyNested = null;
        ObjList<IQueryModel> terminateJoins = terminateLevel.getJoinModels();
        for (int bi = 1, bn = terminateJoins.size(); bi < bn; bi++) {
            IQueryModel branch = terminateJoins.getQuick(bi);
            IQueryModel branchNested = branch.getNestedModel();
            if (isLeftJoin
                    && branchNested != null
                    && branchNested.isCorrelatedAtDepth(depth)
                    && scalarAggregateBodyKind(branchNested, false) == SCALAR_BODY_ZERO_ON_EMPTY) {
                scalarCountBodyNested = branchNested;
                scalarCountDriver = cloneOuterRef(outerRefJoinModel, COUNT_DRIVER_PREFIX, terminateLevel);
                excludeGeneratedColumnsFromWildcard(scalarCountDriver.getNestedModel());
                scalarCountDriver.getNestedModel().setOuterRefWildcardExcluded(true);
                terminateJoins.insert(1, 1, null);
                terminateJoins.setQuick(1, scalarCountDriver);
                for (int i = 1, n = terminateJoins.size(); i < n; i++) {
                    registerDataSourceAlias(terminateLevel, terminateJoins.getQuick(i), i);
                }
                break;
            }
        }

        CharSequence firstCloneAlias = scalarCountDriver != null ? scalarCountDriver.getAlias().token : null;
        // the copy of the outer-ref join of the only branch that takes one, see perSideOuterRefJoins
        IQueryModel soleClone = null;
        int cloneCount = 0;
        int transferredTemplateBase = topInner.getLateralCountTemplates().size();
        // Branch-local guards are consumed inside the loop; the caller's guard state
        // must survive it, or the last branch's guard would leak onto the outer model
        final ExpressionNode savedScalarCountGuard = scalarCountGuard;
        final ExpressionNode savedScalarCountGuardBlocker = scalarCountGuardBlocker;
        final boolean savedScalarCountGuardDisarmed = scalarCountGuardDisarmed;
        for (int bi = 1, bn = terminateJoins.size(); bi < bn; bi++) {
            IQueryModel branch = terminateLevel.getJoinModels().getQuick(bi);
            IQueryModel branchNested = branch.getNestedModel();
            final int originalJoinType = branch.getJoinType();
            final boolean isTrivialOnCondition = isTrivialJoinCondition(branch.getJoinCriteria());

            boolean hasCorrelatedOn = branch.getJoinCriteria() != null
                    && hasCorrelatedExprAtDepth(branch.getJoinCriteria(), depth);
            boolean isNestedCorrelated = branchNested != null
                    && branchNested.isCorrelatedAtDepth(depth);

            if (!hasCorrelatedOn && !isNestedCorrelated) {
                continue;
            }
            if (branchNested == null) {
                continue;
            }

            IQueryModel clonedOuterRef = cloneOuterRef(outerRefJoinModel);
            soleClone = clonedOuterRef;
            cloneCount++;
            CharSequence cloneAlias = clonedOuterRef.getAlias().token;
            if (firstCloneAlias == null) {
                firstCloneAlias = cloneAlias;
            }

            boolean isScalarCountBody = isLeftJoin
                    && scalarCountDriver != null
                    && (branchNested == scalarCountBodyNested
                    || scalarAggregateBodyKind(branchNested, false) == SCALAR_BODY_ZERO_ON_EMPTY);
            int templateBase = templateBuffer.size();
            if (isScalarCountBody) {
                final int outputColumnCount = buildCountTemplates(branchNested, depth);
                retainBaseCompatibleBranchCountTemplates(
                        true, isTrivialOnCondition, templateBase, outputColumnCount
                );
            }

            int aliasSaveBase = saveAndRemapOuterToInnerAlias(cloneAlias);

            if (hasCorrelatedOn) {
                branch.setJoinCriteria(rewriteOuterRefs(branch.getJoinCriteria(), outerToInnerAlias, depth));
            }

            scalarCountGuard = null;
            scalarCountGuardBlocker = null;
            scalarCountGuardDisarmed = false;
            pushDownOuterRefs(
                    null, branchNested, outerToInnerAlias, isLeftJoin,
                    clonedOuterRef, branch, depth
            );
            if (scalarCountDriver != null) {
                ExpressionNode branchCriteria = isScalarCountBody
                        && isTrivialOnCondition
                        && templateBuffer.size() > templateBase
                        && (originalJoinType == IQueryModel.JOIN_CROSS
                        || originalJoinType == IQueryModel.JOIN_INNER)
                        ? null
                        : branch.getJoinCriteria();
                CharSequence branchAlias = branch.getAlias() != null ? branch.getAlias().token : null;
                CharSequence driverAlias = scalarCountDriver.getAlias().token;
                ObjList<CharSequence> outerKeys = outerToInnerAlias.keys();
                for (int i = 0, n = outerKeys.size(); i < n; i++) {
                    CharSequence outerKey = outerKeys.getQuick(i);
                    if (outerKey == null) {
                        continue;
                    }
                    CharSequence branchKey = outerToInnerAlias.get(outerKey);
                    CharSequence driverKey = cloneColumnName(driverAlias, outerKey);
                    ExpressionNode branchRef = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, qualifyWithAlias(branchAlias, branchKey), 0, 0
                    );
                    ExpressionNode driverRef = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, qualifyWithAlias(driverAlias, driverKey), 0, 0
                    );
                    ExpressionNode equality = createBinaryOp("=", branchRef, driverRef);
                    branchCriteria = branchCriteria == null
                            ? equality
                            : createBinaryOp("and", branchCriteria, equality);
                }
                branch.setJoinCriteria(branchCriteria);
                if (branch.getJoinType() == IQueryModel.JOIN_CROSS) {
                    branch.setJoinType(IQueryModel.JOIN_INNER);
                }
            }
            final boolean isPromotedScalarBody = isScalarCountBody
                    && (originalJoinType == IQueryModel.JOIN_LEFT_OUTER
                    || isTrivialOnCondition
                    || templateBuffer.size() > templateBase);
            if (isPromotedScalarBody && templateBuffer.size() > templateBase) {
                if (branch.getJoinType() == IQueryModel.JOIN_CROSS
                        || branch.getJoinType() == IQueryModel.JOIN_INNER) {
                    branch.setJoinType(IQueryModel.JOIN_LEFT_OUTER);
                }
                rejectCorrelatedScalarCountLimit();
                topInner.setLateralCountCoalesceRequired(true);
                topInner.setLateralCountCoalesceGuard(scalarCountGuard);
                transferCountTemplates(topInner, branch.getAlias(), templateBase);
            } else {
                templateBuffer.setPos(templateBase);
            }
            IQueryModel branchTop = branch.getNestedModel();
            ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
            for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
                CharSequence key = oKeys.getQuick(ok);
                if (key == null) continue;
                CharSequence cloneColAlias = outerToInnerAlias.get(key);
                ExpressionNode cloneColNode = expressionNodePool.next().of(
                        ExpressionNode.LITERAL, cloneColAlias, 0, 0);
                ensureColumnInSelect(branchTop, cloneColNode, cloneColAlias);
            }
            excludeGeneratedColumnsFromWildcard(branchTop);
            branchTop.setOuterRefWildcardExcluded(true);

            restoreOuterToInnerAlias(aliasSaveBase);
        }
        scalarCountGuard = savedScalarCountGuard;
        scalarCountGuardBlocker = savedScalarCountGuardBlocker;
        scalarCountGuardDisarmed = savedScalarCountGuardDisarmed;
        if (cloneCount == 1) {
            perSideOuterRefJoins.add(soleClone);
        }

        if (firstCloneAlias != null) {
            // Identity-tracked propagation: walk the projection layers between
            // topInner and terminateLevel deepest-first and chain the alias each
            // layer actually registers into the layer above. The deepest layer
            // sees the driver key qualified with the collision-probed driver
            // alias, so a same-named user column can never be captured. The
            // ordinary (non-driver) path keeps the bare clone token, preserving
            // existing names when no collision exists.
            wrapperKeyLayers.clear();
            for (IQueryModel layer = topInner; layer != terminateLevel; layer = layer.getNestedModel()) {
                wrapperKeyLayers.add(layer);
            }
            if (wrapperKeyLayers.size() == 0) {
                wrapperKeyLayers.add(topInner);
            }
            int deepest = wrapperKeyLayers.size() - 1;
            ObjList<CharSequence> mapKeys = outerToInnerAlias.keys();
            for (int ki = 0, kn = mapKeys.size(); ki < kn; ki++) {
                CharSequence key = mapKeys.getQuick(ki);
                if (key == null) {
                    continue;
                }
                CharSequence cloneColAlias = cloneColumnName(firstCloneAlias, key);
                CharSequence seedToken = scalarCountDriver != null
                        ? qualifyWithAlias(firstCloneAlias, cloneColAlias)
                        : cloneColAlias;
                CharSequence layerAlias = cloneColAlias;
                for (int li = deepest; li >= 0; li--) {
                    CharSequence token = li == deepest ? seedToken : layerAlias;
                    ExpressionNode colNode = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, token, 0, 0);
                    final IQueryModel keyLayer = wrapperKeyLayers.getQuick(li);
                    layerAlias = hasBareWildcard(keyLayer.getBottomUpColumns())
                            ? ensureBaseTagColumn(keyLayer, colNode, layerAlias)
                            : ensureGeneratedKeyColumn(keyLayer, colNode, layerAlias, false);
                    addGroupByKeyIfExplicit(keyLayer, colNode);
                }
                outerToInnerAlias.put(key, layerAlias);
            }
        }
        if (scalarCountDriver != null) {
            rewriteTemplateOuterRefs(
                    topInner.getLateralCountTemplates(),
                    transferredTemplateBase,
                    outerToInnerAlias,
                    depth
            );
        }
        return firstCloneAlias;
    }

    private void pushMatchingPredicates(
            IQueryModel outerModel,
            IQueryModel outerRefBase,
            ObjList<ExpressionNode> predicates,
            int nullExtendedHi,
            SqlExecutionContext sqlExecutionContext
    ) {
        if (outerRefBase == null) {
            return;
        }
        CharSequence baseAlias = outerRefBase.getAlias() != null
                ? outerRefBase.getAlias().token
                : (outerRefBase.getTableNameExpr() != null ? outerRefBase.getTableNameExpr().token : null);
        if (baseAlias == null) {
            return;
        }

        for (int i = 0, n = predicates.size(); i < n; i++) {
            ExpressionNode pred = predicates.getQuick(i);
            if (allLiteralsBelongTo(pred, baseAlias, outerRefBase)
                    && (nullExtendedHi < 0 || isNullRejectingConjunct(outerModel, pred, 0, nullExtendedHi, sqlExecutionContext))) {
                ExpressionNode cloned = ExpressionNode.deepClone(expressionNodePool, pred);
                ExpressionNode existing = outerRefBase.getWhereClause();
                outerRefBase.setWhereClause(
                        existing != null ? createBinaryOp("and", existing, cloned) : cloned
                );
            }
        }
    }

    // Copies outer WHERE predicates that reference a single outer table into
    // the __qdb_outer_ref__ base model, so the DISTINCT subquery filters early.
    // E.g. for: SELECT * FROM orders o ... WHERE o.status = 'ACTIVE'
    //   the __qdb_outer_ref__ base becomes:
    //   (SELECT DISTINCT id FROM orders WHERE status = 'ACTIVE') __qdb_outer_ref__0
    //   instead of scanning the full orders table.
    // When a RIGHT, FULL or SPLICE join after the lateral NULL-extends the outer tables up to nullExtendedHi,
    // only predicates that reject NULL are copied: a row the copy drops would otherwise leave a right row
    // unmatched, and the outer WHERE keeps the NULL-extended row in its place unless it rejects NULL.
    private void pushOuterWhereToRefBases(
            IQueryModel outerModel,
            IQueryModel outerRefSubquery,
            int nullExtendedHi,
            SqlExecutionContext sqlExecutionContext
    ) {
        ExpressionNode where = outerModel.getWhereClause();
        if (where == null) {
            return;
        }

        splitAndPredicates(where, nonCorrelatedPreds);

        pushMatchingPredicates(outerModel, outerRefSubquery.getNestedModel(), nonCorrelatedPreds, nullExtendedHi, sqlExecutionContext);
        for (int i = 1, n = outerRefSubquery.getJoinModels().size(); i < n; i++) {
            pushMatchingPredicates(
                    outerModel,
                    outerRefSubquery.getJoinModels().getQuick(i),
                    nonCorrelatedPreds,
                    nullExtendedHi,
                    sqlExecutionContext
            );
        }
    }

    private void qualifyTemplateSelfRefs(ExpressionNode node, CharSequence alias, CharSequence qualifiedName) {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (Chars.equalsIgnoreCase(node.token, alias)) {
                node.token = qualifiedName;
            }
            return;
        }
        if (node.paramCount < 3) {
            qualifyTemplateSelfRefs(node.lhs, alias, qualifiedName);
            qualifyTemplateSelfRefs(node.rhs, alias, qualifiedName);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                qualifyTemplateSelfRefs(node.args.getQuick(i), alias, qualifiedName);
            }
        }
    }

    private CharSequence qualifyWithAlias(CharSequence alias, CharSequence column) {
        if (alias != null) {
            characterStore.newEntry();
            characterStore.put(alias).put('.').put(column);
            return characterStore.toImmutable();
        }
        return column;
    }

    // True when the name, which a column of a projection over base reads, reads the column source of the
    // FROM clause scope: through the columns that the layers from base down to scope read
    private boolean isReadOfLiftedSource(CharSequence name, IQueryModel base, CharSequence source, IQueryModel scope) {
        CharSequence token = name;
        // the nested models of the layers of a LATERAL body lead down to scope
        for (IQueryModel m = base; m != scope; m = m.getNestedModel()) {
            if (m.getJoinModels().size() > 1 && scopeRelationIndex(token, m) != 0) {
                // the name reads a relation that the layers below do not lead to
                return false;
            }
            if (m.getBottomUpColumns().size() > 0) {
                final QueryColumn column = m.getAliasToColumnMap().get(unqualify(token));
                if (column == null) {
                    // A sibling projection reference stays as a LITERAL on innerVirtualModel while
                    // translatingModel omits the computed sibling alias.
                    return false;
                }
                final ExpressionNode ast = column.getAst();
                if (ast.type != ExpressionNode.LITERAL) {
                    // a computed column
                    return false;
                }
                token = ast.token;
            }
        }
        return isSameScopeColumn(token, source, scope);
    }

    private boolean readsBareLiteralInSet(ExpressionNode node, LowerCaseCharSequenceHashSet aliases) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.LITERAL) {
                if (Chars.indexOfLastUnquoted(node.token, '.') < 0 && aliases.contains(node.token)) {
                    return true;
                }
            } else {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                for (int i = 0, m = node.args.size(); i < m; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
            }
            node = node.lhs != null ? node.lhs : sqlNodeStack.poll();
        }
        return false;
    }

    private boolean readsSiblingSelectAlias(ExpressionNode node, int skipIndex, CharSequence outerRefAlias) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.LITERAL) {
                final CharSequence token = node.token;
                if (Chars.indexOfLastUnquoted(token, '.') < 0
                        && !matchesOuterRefAlias(token, outerRefAlias)) {
                    final int idx = siblingAliasIndexes.get(token);
                    if (idx != -1 && (idx == -2 || idx != skipIndex)) {
                        return true;
                    }
                }
            } else {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                for (int i = 0, m = node.args.size(); i < m; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
            }
            node = node.lhs != null ? node.lhs : sqlNodeStack.poll();
        }
        return false;
    }

    private void rebuildGroupingCols() {
        groupingCols.clear();
        ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int ki = 0, kn = keys.size(); ki < kn; ki++) {
            CharSequence key = keys.getQuick(ki);
            if (key != null) {
                CharSequence value = outerToInnerAlias.get(key);
                if (value != null) {
                    groupingCols.add(expressionNodePool.next().of(
                            ExpressionNode.LITERAL, value, 0, 0
                    ));
                }
            }
        }
    }

    private ExpressionNode rebuildOnFromOuterRefCriteria(
            ObjList<ExpressionNode> predicates,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            IQueryModel branchTop,
            IQueryModel dataSourceLayer,
            CharSequence lateralAlias
    ) throws SqlException {
        ExpressionNode result = null;
        for (int j = 0, sz = predicates.size(); j < sz; j++) {
            ExpressionNode lifted = liftExpression(
                    predicates.getQuick(j), outerRefAlias, outerRefCols, lateralAlias, branchTop, dataSourceLayer
            );
            result = result == null ? lifted : createBinaryOp("and", result, lifted);
        }
        return result;
    }

    // Reduces the outer joins of every layer of a LATERAL body, see reduceLayerOuterJoins(). The layers of a
    // LATERAL body nested in it reduce at their own depth, see reduceNullRejectedOuterJoins().
    private void reduceBodyOuterJoins(IQueryModel model, int depth, SqlExecutionContext sqlExecutionContext) {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            // the wrappers of shared sub-queries, the only models that are not optimisable, come from
            // createOuterRefBase() and createSharedRef() in Pass 2
            assert m.isOptimisable();
            reduceLayerOuterJoins(m, depth, sqlExecutionContext);
            reduceBodyOuterJoins(m.getUnionModel(), depth, sqlExecutionContext);
            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                if (!isLateralJoin(joinModel.getJoinType())) {
                    reduceBodyOuterJoins(joinModel.getNestedModel(), depth, sqlExecutionContext);
                }
            }
        }
    }

    // Plans each RIGHT or FULL join of the layer that terminateWithTaggedPrefix() would repeat per outer key as
    // an INNER join when the rows that it NULL-extends never reach the result, see isNullExtensionRejected().
    // terminateWithTaggedPrefix() repeats the RIGHT and FULL joins at and after the first join whose ON clause
    // reads the outer row, and the joins before it keep their plan. A RIGHT join reduces when a conjunct drops
    // the rows that it NULL-extends on its master side, and a FULL join only when conjuncts drop those on both
    // sides: with its master side alone rejected, it returns the rows of a LEFT join, whose ON clause Pass 2
    // does not decorrelate correctly yet when it reads the outer row, and with its slave side alone, those of
    // a RIGHT join, which terminateWithTaggedPrefix() repeats too. Every join after a reduced join must be an
    // INNER, CROSS or outer join, as in SqlOptimiser.isNullExtensionRejected(): any other join could pair a row
    // that the join NULL-extends with a row that the query returns.
    private void reduceLayerOuterJoins(IQueryModel layer, int depth, SqlExecutionContext sqlExecutionContext) {
        final ObjList<IQueryModel> joinModels = layer.getJoinModels();
        final int n = joinModels.size();
        if (n < 2 || !layer.isCorrelatedAtDepth(depth)) {
            return;
        }
        // The layer must read the outer row only through ON clauses and WHERE: Pass 2 decorrelates an INNER join
        // to a correlated sub-query wrongly in some shapes, so a join reduced next to one could return wrong rows
        // that its outer join does not.
        if (layer.getNestedModel() != null && layer.getNestedModel().isCorrelatedAtDepth(depth)) {
            return;
        }
        int lastNonRelationalJoin = 0;
        int firstOuterRowRead = n;
        for (int i = 1; i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            if (joinModel.getNestedModel() != null && joinModel.getNestedModel().isCorrelatedAtDepth(depth)) {
                return;
            }
            if (!isRelationalJoin(joinModel.getJoinType())) {
                lastNonRelationalJoin = i;
            }
            if (joinModel.getJoinCriteria() != null && hasCorrelatedExprAtDepth(joinModel.getJoinCriteria(), depth)) {
                // A reduced join moves the outer-ref join ahead of the LEFT joins after it, see
                // outerRefInsertPos(), and Pass 2 does not decorrelate the ON clause of a LEFT join that
                // reads the outer row correctly yet.
                if (joinModel.getJoinType() == IQueryModel.JOIN_LEFT_OUTER) {
                    return;
                }
                if (firstOuterRowRead == n) {
                    firstOuterRowRead = i;
                }
            }
        }
        // Every RIGHT or FULL join from the first join that reads the outer row on reduces, or none does: a join
        // that keeps its outer join would see the INNER joins reduced after it as tagged joins whose ON clauses
        // read the outer row, a mix that the layer as written does not have. The joins reduce from the last
        // one, so that the ON clause of a later join planned as an INNER join counts for the joins before it.
        reducedJoinIndexes.clear();
        for (int i = n - 1; i >= firstOuterRowRead; i--) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            final int joinType = joinModel.getJoinType();
            if (!isRightOrFullJoin(joinType)) {
                continue;
            }
            if (i < lastNonRelationalJoin
                    || !isNullExtensionRejected(layer, 0, i - 1, i, sqlExecutionContext)
                    || (joinType == IQueryModel.JOIN_FULL_OUTER && !isNullExtensionRejected(layer, i, i, i, sqlExecutionContext))) {
                for (int j = 0, m = reducedJoinIndexes.size(); j < m; j += 2) {
                    joinModels.getQuick(reducedJoinIndexes.getQuick(j)).setJoinType(reducedJoinIndexes.getQuick(j + 1));
                }
                return;
            }
            reducedJoinIndexes.add(i);
            reducedJoinIndexes.add(joinType);
            joinModel.setJoinType(IQueryModel.JOIN_INNER);
        }
    }

    // Pass 1b. A RIGHT or FULL join of a LATERAL body whose ON clause reads the outer row keeps the rows that it
    // NULL-extends once per outer key, so terminateWithTaggedPrefix() CROSS joins the side that the join keeps
    // with the distinct outer keys, and the join reads that side once per key. When a WHERE conjunct of the
    // layer, or an ON conjunct of a later INNER join, drops every row that the join NULL-extends, the join
    // returns the rows of an INNER join, which needs no such copy. The pass plans each such join as an INNER
    // join, see reduceLayerOuterJoins(), before Pass 2 reads any join type. A body that reads the designated
    // timestamp of its rows keeps its outer joins, see hasTimestampDependentModel().
    private void reduceNullRejectedOuterJoins(IQueryModel model, int lateralDepth, SqlExecutionContext sqlExecutionContext) {
        if (model == null) {
            return;
        }
        // the wrappers of shared sub-queries, the only models that are not optimisable, come from
        // createOuterRefBase() and createSharedRef() in Pass 2
        assert model.isOptimisable();
        reduceNullRejectedOuterJoins(model.getNestedModel(), lateralDepth, sqlExecutionContext);
        reduceNullRejectedOuterJoins(model.getUnionModel(), lateralDepth, sqlExecutionContext);
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            final IQueryModel nested = joinModel.getNestedModel();
            if (isLateralJoin(joinModel.getJoinType())) {
                final int depth = lateralDepth + 1;
                outerReductionModels.add(model);
                outerReductionJoinIndexes.add(i);
                try {
                    if (!hasTimestampDependentModel(nested)) {
                        reduceBodyOuterJoins(nested, depth, sqlExecutionContext);
                    }
                    reduceNullRejectedOuterJoins(nested, depth, sqlExecutionContext);
                } finally {
                    outerReductionModels.setPos(outerReductionModels.size() - 1);
                    outerReductionJoinIndexes.setPos(outerReductionJoinIndexes.size() - 1);
                }
            } else {
                reduceNullRejectedOuterJoins(nested, lateralDepth, sqlExecutionContext);
            }
        }
    }

    // The optimiser processes a shared sub-query of sharedModels where it meets the sub-query itself,
    // which it must meet before any wrapper of it in the order in which it walks the FROM clauses, see
    // SqlOptimiser.rewriteSelectClause(). Pass 3 can remove the join that holds the sub-query itself,
    // and a copy of an outer-ref join that reads it through a wrapper can come ahead of that join, so
    // the first reference in that order takes the sub-query itself, and the others read it through
    // wrappers. The join planner reorders the references afterwards, and the code generator builds the
    // sub-query at whichever reference it reaches first, see SharedPrimary.
    private void rehomeSharedSubqueries(IQueryModel model) {
        rehomedSubqueries.clear();
        rehomeSharedSubqueries0(model);
    }

    private void rehomeSharedSubqueries0(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            final IQueryModel nested = joinModel.getNestedModel();
            final QueryModel subquery = nested instanceof QueryModelWrapper wrapper ? wrapper.getDelegate() : null;
            final QueryModel shared = subquery != null ? subquery : nested instanceof QueryModel held && sharedModels.contains(held) ? held : null;
            if (shared == null || !sharedModels.contains(shared)) {
                rehomeSharedSubqueries0(nested);
            } else if (rehomedSubqueries.add(shared)) {
                if (nested != shared) {
                    joinModel.setNestedModel(shared);
                }
                rehomeSharedSubqueries0(shared);
            } else if (nested == shared) {
                joinModel.setNestedModel(createSharedRef(shared));
            }
        }
        rehomeSharedSubqueries0(model.getUnionModel());
    }

    private void rejectCorrelatedGroupingSets(IQueryModel model, int depth) throws SqlException {
        IQueryModel current = model;
        while (current != null) {
            if (current.hasGroupingSets() && current.isCorrelatedAtDepth(depth)) {
                // SqlOptimiser.rewriteSampleBy() runs first and turns SAMPLE BY grouping sets into
                // GROUP BY with the time bucket as a key, or rejects them. A query without a
                // GROUP BY clause therefore still has a key, and the error points at the first one.
                int position = current.getGroupByPosition();
                if (position == 0) {
                    assert current.getSampleBy() == null && current.getGroupBy().size() > 0;
                    position = current.getGroupBy().getQuick(0).position;
                }
                throw SqlException.$(position, "correlated GROUPING SETS are not supported with LATERAL");
            }
            for (int i = 1, n = current.getJoinModels().size(); i < n; i++) {
                rejectCorrelatedGroupingSets(current.getJoinModels().getQuick(i).getNestedModel(), depth);
            }
            if (current.getUnionModel() != null) {
                rejectCorrelatedGroupingSets(current.getUnionModel(), depth);
            }
            current = current.getNestedModel();
        }
    }

    private void rejectCorrelatedScalarCountLimit() throws SqlException {
        if (scalarCountGuardBlocker != null) {
            throw SqlException.position(scalarCountGuardBlocker.position)
                    .put("LIMIT referencing an outer column is not supported over a scalar count ")
                    .put("in a correlated lateral sub-query; use a constant or bind variable");
        }
    }

    // Iterative copy-on-write leaf replacement using post-order two-stack traversal.
    private ExpressionNode replaceColumnRef(
            ExpressionNode node,
            CharSequence qualifiedRef,
            ExpressionNode replacement
    ) {
        if (node == null) {
            return null;
        }

        sqlNodeStack.clear();
        sqlNodeStack2.clear();
        sqlNodeStack.push(node);
        while (!sqlNodeStack.isEmpty()) {
            ExpressionNode current = sqlNodeStack.pop();
            sqlNodeStack2.push(current);
            if (current.type != ExpressionNode.LITERAL && current.type != ExpressionNode.CONSTANT) {
                if (current.lhs != null) {
                    sqlNodeStack.push(current.lhs);
                }
                if (current.rhs != null) {
                    sqlNodeStack.push(current.rhs);
                }
            }
        }

        while (!sqlNodeStack2.isEmpty()) {
            ExpressionNode orig = sqlNodeStack2.pop();
            if (orig.type == ExpressionNode.LITERAL) {
                sqlNodeStack.push(Chars.equalsIgnoreCase(orig.token, qualifiedRef)
                        ? ExpressionNode.deepClone(expressionNodePool, replacement)
                        : orig);
            } else if (orig.type == ExpressionNode.CONSTANT) {
                sqlNodeStack.push(orig);
            } else {
                ExpressionNode newRhs = orig.rhs != null ? sqlNodeStack.pop() : null;
                ExpressionNode newLhs = orig.lhs != null ? sqlNodeStack.pop() : null;
                if (newLhs == orig.lhs && newRhs == orig.rhs) {
                    sqlNodeStack.push(orig);
                } else {
                    ExpressionNode clone = expressionNodePool.next().of(
                            orig.type, orig.token, orig.precedence, orig.position
                    );
                    clone.paramCount = orig.paramCount;
                    clone.lhs = newLhs;
                    clone.rhs = newRhs;
                    sqlNodeStack.push(clone);
                }
            }
        }
        return sqlNodeStack.pop();
    }

    private void replaceColumnRefInModel(
            IQueryModel outerModel,
            CharSequence qualifiedRef,
            ExpressionNode replacement
    ) {
        ObjList<QueryColumn> outerCols = outerModel.getBottomUpColumns();
        for (int i = 0, n = outerCols.size(); i < n; i++) {
            QueryColumn col = outerCols.getQuick(i);
            ExpressionNode rewritten = replaceColumnRef(col.getAst(), qualifiedRef, replacement);
            if (rewritten != col.getAst()) {
                col.of(col.getAlias(), rewritten);
            }
        }

        ObjList<ExpressionNode> orderBy = outerModel.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            ExpressionNode rewritten = replaceColumnRef(orderBy.getQuick(i), qualifiedRef, replacement);
            if (rewritten != orderBy.getQuick(i)) {
                orderBy.setQuick(i, rewritten);
            }
        }
    }

    private ExpressionNode replaceLateralCountPlaceholder(ExpressionNode node, CharSequence columnRef) {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL && Chars.equals(node.token, LATERAL_COUNT_PLACEHOLDER)) {
            node.token = columnRef;
            return node;
        }
        replaceLateralCountPlaceholder(node.lhs, columnRef);
        replaceLateralCountPlaceholder(node.rhs, columnRef);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            replaceLateralCountPlaceholder(node.args.getQuick(i), columnRef);
        }
        return node;
    }

    private void reserveWildcardAliases(ExpressionNode wildcard, IQueryModel baseModel) {
        final ObjList<IQueryModel> models = baseModel.getJoinModels();
        final int dot = Chars.indexOfLastUnquoted(wildcard.token, '.');
        if (dot > -1) {
            final int index = baseModel.getModelAliasIndex(wildcard.token, 0, dot);
            if (index > -1) {
                reserveWildcardAliases(models.getQuick(index));
            }
            return;
        }

        boolean hasStandaloneUnnest = false;
        for (int i = 1, n = models.size(); i < n; i++) {
            if (models.getQuick(i).isStandaloneUnnest()) {
                hasStandaloneUnnest = true;
                break;
            }
        }
        for (int i = hasStandaloneUnnest ? 1 : 0, n = models.size(); i < n; i++) {
            reserveWildcardAliases(models.getQuick(i));
        }
    }

    private void reserveWildcardAliases(IQueryModel sourceModel) {
        IQueryModel current = sourceModel;
        while (current != null) {
            final ObjList<CharSequence> columnNames = current.getWildcardColumnNames();
            if (columnNames.size() > 0) {
                boolean hasReservedBareWildcardAliases = false;
                for (int i = 0, n = columnNames.size(); i < n; i++) {
                    final CharSequence name = columnNames.getQuick(i);
                    final QueryColumn column = current.getAliasToColumnMap().get(name);
                    if (column == null || !column.isIncludeIntoWildcard()) {
                        continue;
                    }
                    final ExpressionNode ast = column.getAst();
                    if (ast != null && ast.isWildcard() && current.getNestedModel() != null) {
                        final boolean isBareWildcard = Chars.indexOfLastUnquoted(ast.token, '.') < 0;
                        if (isBareWildcard) {
                            if (hasReservedBareWildcardAliases) {
                                continue;
                            }
                            hasReservedBareWildcardAliases = true;
                        } else if (hasEarlierQualifiedWildcardSource(current, columnNames, i, ast)) {
                            continue;
                        }
                        reserveWildcardAliases(ast, current.getNestedModel());
                    } else {
                        carrierAliases.add(name);
                    }
                }
                return;
            }
            current = current.getNestedModel();
        }
    }

    private boolean resolveColumnInChild(CharSequence columnName, IQueryModel model) {
        for (int i = 0, n = model.getJoinModels().size(); i < n; i++) {
            IQueryModel jm = model.getJoinModels().getQuick(i);
            if (jm.getAliasToColumnNameMap().size() > 0 && !isWildcard(jm.getBottomUpColumns())) {
                if (jm.getAliasToColumnNameMap().contains(columnName)) {
                    return true;
                }
            } else {
                IQueryModel nested = jm.getNestedModel();
                if (nested != null && resolveColumnInChild(columnName, nested)) {
                    return true;
                }
            }
        }
        return false;
    }

    // Returns the name, qualified as the placeholder is, of the column through which the FROM clause base, or
    // the lateral join when joinModel is not null, passes on the lifted column of the binding
    private CharSequence resolveLiftedColumn(
            ExpressionNode placeholder,
            int bindingId,
            IQueryModel base,
            IQueryModel joinModel
    ) throws SqlException {
        final CharSequence token = placeholder.token;
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        final IQueryModel producer;
        if (joinModel != null) {
            producer = joinModel;
        } else if (dot > 0) {
            // liftLeaf() qualifies the placeholder with the alias of the lateral join, a relation of base
            producer = base.getJoinModels().getQuick(base.getModelAliasIndex(token, 0, dot));
        } else {
            producer = base;
        }
        final CharSequence name = traceLiftedColumn(
                producer,
                liftBindingSources.getQuick(bindingId),
                liftBindingScopes.getQuick(bindingId),
                placeholder.position
        );
        if (dot < 0) {
            return name;
        }
        characterStore.newEntry();
        characterStore.put(token, 0, dot + 1).put(name);
        return characterStore.toImmutable();
    }

    private boolean resolvesToScalarCount(CharSequence token, IQueryModel layer, int depth) {
        if (token == null || layer == null || depth > 16) {
            return false;
        }
        final IQueryModel below = layer.getNestedModel();
        if (below == null) {
            return false;
        }
        CharSequence name = token;
        final int dot = Chars.indexOfLastUnquoted(name, '.');
        if (dot >= 0) {
            name = name.subSequence(dot + 1, name.length());
        }
        final ObjList<QueryColumn> cols = below.getBottomUpColumns();
        if (cols.size() == 0) {
            // a layer that projects nothing of its own passes the name straight down
            return resolvesToScalarCount(token, below, depth + 1);
        }
        for (int i = 0, n = cols.size(); i < n; i++) {
            final QueryColumn col = cols.getQuick(i);
            if (Chars.equalsIgnoreCase(col.getAlias(), name)) {
                final ExpressionNode ast = col.getAst();
                if (isCountAggregate(ast)) {
                    return true;
                }
                if (ast != null && ast.type == ExpressionNode.LITERAL) {
                    return resolvesToScalarCount(ast.token, below, depth + 1);
                }
                return false;
            }
        }
        return false;
    }

    private void restoreOuterToInnerAlias(int aliasSaveBase) {
        ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
        int savedIdx = aliasSaveBase;
        for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
            CharSequence key = oKeys.getQuick(ok);
            if (key == null) continue;
            outerToInnerAlias.put(key, outerAliasSaveStack.getQuick(savedIdx));
            savedIdx++;
        }
        outerAliasSaveStack.setPos(aliasSaveBase);

        rebuildGroupingCols();
    }

    private void retainBaseCompatibleBranchCountTemplates(
            boolean isLeftJoin,
            boolean isTrivialOnCondition,
            int base,
            int outputColumnCount
    ) {
        if (!isTrivialOnCondition) {
            if (isLeftJoin) {
                retainBaseCompatibleCountTemplates(base, outputColumnCount);
            } else {
                templateBuffer.setPos(base);
            }
        }
    }

    private void retainBaseCompatibleCountTemplates(int base, int outputColumnCount) {
        int writeIndex = base;
        for (int i = base, n = templateBuffer.size(); i < n; i++) {
            QueryColumn template = templateBuffer.getQuick(i);
            if (isBaseCompatibleCountTemplate(template, outputColumnCount)) {
                templateBuffer.setQuick(writeIndex++, template);
            }
        }
        templateBuffer.setPos(writeIndex);
    }

    private void rewriteExpressionList(
            ObjList<ExpressionNode> list,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        for (int i = 0, n = list.size(); i < n; i++) {
            ExpressionNode expr = list.getQuick(i);
            if (hasCorrelatedExprAtDepth(expr, depth)) {
                list.setQuick(i,
                        rewriteOuterRefs(expr, outerToInnerAlias, depth));
            }
        }
    }

    private void rewriteOuterRefColumns(
            IQueryModel model,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        ObjList<QueryColumn> cols = model.getBottomUpColumns();
        if (cols.size() == 0) {
            return;
        }
        for (int j = cols.size() - 1; j >= 0; j--) {
            QueryColumn col = cols.getQuick(j);
            if (col.getAst().isWildcard()) {
                continue;
            }
            ExpressionNode ast = col.getAst();
            if (ast != null
                    && ast.type == ExpressionNode.LITERAL
                    && matchesOuterRefAlias(ast.token, outerRefAlias)) {
                CharSequence innerEquiv = lookupOuterRefAlias(ast.token, outerRefAlias, aliasMap);
                if (innerEquiv != null) {
                    col.of(col.getAlias(), expressionNodePool.next().of(
                            ExpressionNode.LITERAL, innerEquiv, ast.precedence, ast.position
                    ), col.isIncludeIntoWildcard());
                } else {
                    model.removeColumn(j);
                    continue;
                }
            } else {
                ExpressionNode rewritten = rewriteOuterRefs(ast, aliasMap, 0);
                if (rewritten != ast) {
                    col.of(col.getAlias(), rewritten, col.isIncludeIntoWildcard());
                }
            }

            if (col instanceof WindowExpression we) {
                final ObjList<ExpressionNode> partitionBy = we.getPartitionBy();
                for (int wi = 0, wn = partitionBy.size(); wi < wn; wi++) {
                    partitionBy.setQuick(wi, rewriteOuterRefs(partitionBy.getQuick(wi), aliasMap, 0));
                }
                final ObjList<ExpressionNode> winOrderBy = we.getOrderBy();
                for (int wi = 0, wn = winOrderBy.size(); wi < wn; wi++) {
                    winOrderBy.setQuick(wi, rewriteOuterRefs(winOrderBy.getQuick(wi), aliasMap, 0));
                }
            }
        }
    }

    private void rewriteOuterRefExprs(
            ObjList<ExpressionNode> exprs,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        for (int i = 0, n = exprs.size(); i < n; i++) {
            ExpressionNode node = exprs.getQuick(i);
            if (node != null && node.type == ExpressionNode.LITERAL
                    && matchesOuterRefAlias(node.token, outerRefAlias)) {
                CharSequence innerEquiv = lookupOuterRefAlias(node.token, outerRefAlias, aliasMap);
                if (innerEquiv != null) {
                    node.token = innerEquiv;
                }
            }
        }
    }

    private ExpressionNode rewriteOuterRefs(
            ExpressionNode node,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.QUERY && node.queryModel != null) {
            rewriteOuterRefsInSubquery(node.queryModel, outerToInnerAlias, depth);
            return node;
        }
        if (node.type == ExpressionNode.LITERAL) {
            CharSequence mapped = outerToInnerAlias.get(node.token);
            if (mapped != null) {
                return expressionNodePool.next().of(
                        ExpressionNode.LITERAL, mapped, node.precedence, node.position
                );
            }

            int dot = Chars.indexOf(node.token, '.');
            if (dot > 0 && Chars.startsWith(node.token, OUTER_REF_PREFIX)) {
                mapped = outerToInnerAlias.get(node.token, dot + 1, node.token.length());
                if (mapped != null) {
                    return expressionNodePool.next().of(
                            ExpressionNode.LITERAL, mapped, node.precedence, node.position
                    );
                }
            }

            if (Chars.indexOf(node.token, '.') < 0 && node.lateralDepth == depth) {
                ObjList<CharSequence> keys = outerToInnerAlias.keys();
                for (int i = 0, n = keys.size(); i < n; i++) {
                    CharSequence key = keys.getQuick(i);
                    if (key != null) {
                        int kDot = Chars.indexOf(key, '.');
                        if (kDot > 0 && Chars.equalsIgnoreCase(
                                node.token, key, kDot + 1, key.length())) {
                            mapped = outerToInnerAlias.get(key);
                            if (mapped != null) {
                                return expressionNodePool.next().of(
                                        ExpressionNode.LITERAL, mapped, node.precedence, node.position
                                );
                            }
                        }
                    }
                }
            }
            return node;
        }
        node.lhs = rewriteOuterRefs(node.lhs, outerToInnerAlias, depth);
        node.rhs = rewriteOuterRefs(node.rhs, outerToInnerAlias, depth);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            node.args.setQuick(i, rewriteOuterRefs(
                    node.args.getQuick(i), outerToInnerAlias, depth));
        }
        if (node.windowExpression != null) {
            ObjList<ExpressionNode> partitionBy = node.windowExpression.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                partitionBy.setQuick(i, rewriteOuterRefs(
                        partitionBy.getQuick(i), outerToInnerAlias, depth));
            }
            ObjList<ExpressionNode> winOrderBy = node.windowExpression.getOrderBy();
            for (int i = 0, n = winOrderBy.size(); i < n; i++) {
                winOrderBy.setQuick(i, rewriteOuterRefs(
                        winOrderBy.getQuick(i), outerToInnerAlias, depth));
            }
        }
        return node;
    }

    private void rewriteOuterRefsInModelClauses(
            IQueryModel model,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap
    ) {
        ExpressionNode where = model.getWhereClause();
        if (where != null) {
            ExpressionNode rewritten = rewriteOuterRefs(where, aliasMap, 0);
            if (rewritten != where) {
                model.setWhereClause(rewritten);
            }
        }
        ObjList<ExpressionNode> groupBy = model.getGroupBy();
        for (int j = 0, sz = groupBy.size(); j < sz; j++) {
            groupBy.setQuick(j, rewriteOuterRefs(groupBy.getQuick(j), aliasMap, 0));
        }
        ObjList<ExpressionNode> orderBy = model.getOrderBy();
        for (int j = 0, sz = orderBy.size(); j < sz; j++) {
            orderBy.setQuick(j, rewriteOuterRefs(orderBy.getQuick(j), aliasMap, 0));
        }
        if (model.getSampleBy() != null) {
            model.setSampleBy(rewriteOuterRefs(model.getSampleBy(), aliasMap, 0));
        }
        ObjList<ExpressionNode> latestBy = model.getLatestBy();
        for (int j = 0, sz = latestBy.size(); j < sz; j++) {
            latestBy.setQuick(j, rewriteOuterRefs(latestBy.getQuick(j), aliasMap, 0));
        }
        for (int j = 1, sz = model.getJoinModels().size(); j < sz; j++) {
            IQueryModel jm = model.getJoinModels().getQuick(j);
            ExpressionNode jc = jm.getJoinCriteria();
            if (jc != null) {
                ExpressionNode rewritten = rewriteOuterRefs(jc, aliasMap, 0);
                if (rewritten != jc) {
                    jm.setJoinCriteria(rewritten);
                }
            }
        }
    }

    // Rewrites outer-ref aliases inside subquery expressions (e.g., IN (SELECT ...)).
    // Defensive programming
    private void rewriteOuterRefsInSubquery(
            IQueryModel subquery,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        ObjList<QueryColumn> cols = subquery.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            QueryColumn col = cols.getQuick(i);
            ExpressionNode ast = col.getAst();
            ExpressionNode rewritten = rewriteOuterRefs(ast, outerToInnerAlias, depth);
            if (rewritten != ast) {
                col.of(col.getAlias(), rewritten);
            }
        }
        if (subquery.getWhereClause() != null) {
            subquery.setWhereClause(
                    rewriteOuterRefs(subquery.getWhereClause(), outerToInnerAlias, depth)
            );
        }
        ObjList<ExpressionNode> orderBy = subquery.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            orderBy.setQuick(i,
                    rewriteOuterRefs(orderBy.getQuick(i), outerToInnerAlias, depth));
        }
        ObjList<ExpressionNode> groupBy = subquery.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            groupBy.setQuick(i,
                    rewriteOuterRefs(groupBy.getQuick(i), outerToInnerAlias, depth));
        }
        if (subquery.getSampleBy() != null) {
            subquery.setSampleBy(
                    rewriteOuterRefs(subquery.getSampleBy(), outerToInnerAlias, depth));
        }
        ObjList<ExpressionNode> latestBy = subquery.getLatestBy();
        for (int i = 0, n = latestBy.size(); i < n; i++) {
            latestBy.setQuick(i,
                    rewriteOuterRefs(latestBy.getQuick(i), outerToInnerAlias, depth));
        }
        if (subquery.getLimitLo() != null) {
            subquery.setLimit(
                    rewriteOuterRefs(subquery.getLimitLo(), outerToInnerAlias, depth),
                    subquery.getLimitHi() != null
                            ? rewriteOuterRefs(subquery.getLimitHi(), outerToInnerAlias, depth)
                            : null
            );
        }
        for (int i = 1, n = subquery.getJoinModels().size(); i < n; i++) {
            IQueryModel jm = subquery.getJoinModels().getQuick(i);
            if (jm.getJoinCriteria() != null) {
                jm.setJoinCriteria(
                        rewriteOuterRefs(jm.getJoinCriteria(), outerToInnerAlias, depth)
                );
            }
        }
        if (subquery.getNestedModel() != null) {
            rewriteOuterRefsInSubquery(subquery.getNestedModel(), outerToInnerAlias, depth);
        }
        if (subquery.getUnionModel() != null) {
            rewriteOuterRefsInSubquery(subquery.getUnionModel(), outerToInnerAlias, depth);
        }
    }

    private void rewriteSelectExpressions(
            IQueryModel inner,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        if (inner.isOwnCorrelatedAtDepth(depth, CORRELATED_PROJECTION)) {
            for (int i = 0, n = inner.getBottomUpColumns().size(); i < n; i++) {
                QueryColumn col = inner.getBottomUpColumns().getQuick(i);
                ExpressionNode ast = col.getAst();
                if (hasCorrelatedExprAtDepth(ast, depth)) {
                    col.of(col.getAlias(),
                            rewriteOuterRefs(ast, outerToInnerAlias, depth));
                }
            }
        }
    }

    // A branch template materializes on the enclosing body, where the outer value
    // must resolve through an alias visible from that body rather than through the
    // nullable clone threaded inside the branch. Regular branches bind before the
    // map switches to the branch clone; per-side branches bind after publishing the
    // count driver's alias through the enclosing projection layers.
    private void rewriteTemplateOuterRefs(
            ObjList<QueryColumn> templates,
            int templateBase,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        for (int i = templateBase, n = templates.size(); i < n; i++) {
            QueryColumn template = templates.getQuick(i);
            ExpressionNode ast = template.getAst();
            if (ast != null) {
                template.of(template.getAlias(), rewriteOuterRefs(ast, outerToInnerAlias, depth));
            }
        }
    }

    private ExpressionNode rowOneConstant() {
        return expressionNodePool.next().of(ExpressionNode.CONSTANT, "1", 0, 0);
    }

    // Builds the data source for __qdb_outer_ref__ by cloning the outer model(s)
    // that provide correlated columns. The caller wraps this with DISTINCT and
    // explicit SELECT of only the correlated columns, e.g.:
    //
    //   SELECT DISTINCT o.id AS __qdb_outer_ref__0_id FROM orders o
    //
    // When correlated columns come from multiple outer join models (e.g. t1.a
    // and t2.b), this method reconstructs the join structure so the DISTINCT
    // subquery sees all required sources.
    //
    private int saveAndRemapOuterToInnerAlias(CharSequence cloneAlias) {
        int aliasSaveBase = outerAliasSaveStack.size();
        ObjList<CharSequence> oKeys = outerToInnerAlias.keys();
        for (int ok = 0, okn = oKeys.size(); ok < okn; ok++) {
            CharSequence key = oKeys.getQuick(ok);
            if (key == null) continue;
            outerAliasSaveStack.add(outerToInnerAlias.get(key));
            outerToInnerAlias.put(key, cloneColumnName(cloneAlias, key));
        }
        return aliasSaveBase;
    }

    private int scalarAggregateBodyKind(IQueryModel model, boolean allowFilterLift) throws SqlException {
        scalarCountFilterLiftable = false;
        isScalarBodyDroppedByLimit = false;
        // Lifting a filter out of the body exposes every other column of that body
        // to rows the filter would have removed, and only the count is compensated.
        // While the body projects nothing but the count there is no other column to
        // get wrong.
        final boolean liftable = allowFilterLift && bodyProjectsOnlyScalarCount(model);
        boolean liftRequired = false;
        IQueryModel current = model;
        boolean hasColumnLimit = false;
        boolean hasUnprovableLimit = false;
        while (current != null) {
            // Set-operation bodies compensate each scalar-aggregate branch individually in
            // decorrelateSetOp() rather than at the enclosing LATERAL join.
            if (current.getUnionModel() != null) {
                return SCALAR_BODY_NONE;
            }
            ExpressionNode limitHi = current.getLimitHi();
            ExpressionNode limitLo = current.getLimitLo();
            // report a provable negative with the specific message, ahead of the
            // generic unprovable one - compensateLimit would reject it regardless
            rejectNegativeLateralLimit(limitLo);
            rejectNegativeLateralLimit(limitHi);
            switch (classifyLateralLimit(limitLo, limitHi)) {
                case ROW_DROPPED -> {
                    // body provably yields no rows: NULL fill is correct, no compensation
                    isScalarBodyDroppedByLimit = true;
                    return SCALAR_BODY_NONE;
                }
                case ROW_UNPROVABLE -> {
                    // decided at execution time by the guard accumulateScalarCountGuard
                    // builds; only the guarded zero-on-empty compensation may proceed
                    hasColumnLimit |= hasColumnRef(limitLo) || hasColumnRef(limitHi);
                    hasUnprovableLimit = true;
                }
                default -> {
                }
            }
            if (current.getSampleBy() != null
                    || current.getFillStride() != null
                    || current.getLatestBy().size() > 0) {
                return SCALAR_BODY_NONE;
            }
            // A GROUP BY on the aggregate's own layer partitions the counted input,
            // so the empty group really is gone and NULL is right. A GROUP BY above
            // the aggregate instead groups the single count row by a value that row
            // determines: one group in, one group out, so the row survives.
            if (current.getGroupBy().size() > 0
                    && (hasAggregateFunctions(current)
                    || classifyGroupByOnZeroCountRow(current) != ROW_KEPT)) {
                return SCALAR_BODY_NONE;
            }
            if (hasAggregateFunctions(current)) {
                // a window join, explicit GROUP BY, SAMPLE BY, or LATEST ON on the
                // aggregate's own FROM chain yields zero rows on empty input
                if (hasNonScalarAggregateInput(current)) {
                    return SCALAR_BODY_NONE;
                }
                ObjList<QueryColumn> columns = current.getBottomUpColumns();
                boolean hasBaseCountAggregate = false;
                boolean hasZeroOnEmpty = false;
                for (int i = 0, n = columns.size(); i < n; i++) {
                    QueryColumn column = columns.getQuick(i);
                    ExpressionNode ast = column.getAst();
                    if (ast == null || column instanceof WindowExpression) {
                        continue;
                    }
                    if (hasGroupingKeyRef(ast)) {
                        return SCALAR_BODY_NONE;
                    }
                    hasBaseCountAggregate |= isCountAggregate(ast);
                    hasZeroOnEmpty |= hasZeroOnEmptyAggregate(ast);
                }
                if (hasZeroOnEmpty) {
                    if (hasColumnLimit && !hasBaseCountAggregate) {
                        return SCALAR_BODY_NONE;
                    }
                    scalarCountFilterLiftable = liftRequired;
                    return SCALAR_BODY_ZERO_ON_EMPTY;
                }
                // a plain scalar body has no run-time guard mechanism, so promoting
                // the join is only sound when the LIMIT provably keeps the row
                return hasUnprovableLimit ? SCALAR_BODY_NONE : SCALAR_BODY_PLAIN;
            }
            // A join above the aggregate keeps the count row exactly once only when
            // every other operand yields exactly one row. An empty operand removes
            // the row, and an N-row operand repeats it N times, while the coalesce
            // above can only ever produce a single compensated row - the general
            // path has no way to reproduce either. The per-join-model path handles
            // arbitrary cardinality and is reached when the count body is not the
            // first operand; this arm only has to be sound, not complete.
            if (current.getJoinModels().size() > 1 && !joinKeepsSingleRow(current)) {
                return SCALAR_BODY_NONE;
            }
            // A filter above the aggregate that accepts every count can stay where
            // it is: it never removes a row, so the compensation below it is sound.
            // One that rejects some counts cannot stay, because coalesce(cnt, 0)
            // cannot tell a group the filter rejected from a group that never
            // existed - both reach the outer projection as NULL. Such a filter is
            // instead lifted into the guard, where it judges the compensated value
            // and the two cases separate again.
            if (isNonTotalFilter(current.getPostJoinWhereClause(), current)) {
                return SCALAR_BODY_NONE;
            }
            final ExpressionNode where = current.getWhereClause();
            if (isNonTotalFilter(where, current)) {
                // decidable over the count domain, or there is nothing to lift
                if (!liftable || !truthIntervalOf(where, current, 0, false)) {
                    return SCALAR_BODY_NONE;
                }
                liftRequired = true;
            }
            current = current.getNestedModel();
        }
        return SCALAR_BODY_NONE;
    }

    private int scalarAggregateErrorPosition(IQueryModel branch) {
        for (IQueryModel m = branch; ; m = m.getNestedModel()) {
            assert m != null;
            final ObjList<QueryColumn> cols = m.getBottomUpColumns();
            for (int i = 0, n = cols.size(); i < n; i++) {
                final QueryColumn col = cols.getQuick(i);
                final ExpressionNode ast = col.getAst();
                if (ast == null || col instanceof WindowExpression) {
                    continue;
                }
                final int pos = findGroupByFuncPosition(ast);
                if (pos >= 0) {
                    return pos;
                }
            }
        }
    }

    private int scanModelForCorrelatedRefs(
            IQueryModel current,
            IQueryModel outerModel,
            int lateralJoinIndex,
            int lateralDepth,
            ObjList<LowerCaseCharSequenceIntHashMap> correlatedColumns
    ) {
        int flags = 0;
        boolean baseline = hasCorrelation;
        ObjList<QueryColumn> cols = current.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            collectCorrelatedRef(cols.getQuick(i).getAst(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        }
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_PROJECTION;
        }
        hasCorrelation = baseline;

        collectCorrelatedRef(current.getWhereClause(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_WHERE;
        }
        hasCorrelation = baseline;

        ObjList<ExpressionNode> orderBy = current.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            collectCorrelatedRef(orderBy.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        }
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_ORDER_BY;
        }
        hasCorrelation = baseline;

        ObjList<ExpressionNode> groupBy = current.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            collectCorrelatedRef(groupBy.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        }
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_GROUP_BY;
        }
        hasCorrelation = baseline;

        collectCorrelatedRef(current.getSampleBy(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_SAMPLE_BY;
        }
        hasCorrelation = baseline;

        ObjList<ExpressionNode> latestBy = current.getLatestBy();
        for (int i = 0, n = latestBy.size(); i < n; i++) {
            collectCorrelatedRef(latestBy.getQuick(i), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        }
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_LATEST_BY;
        }
        hasCorrelation = baseline;

        collectCorrelatedRef(current.getLimitLo(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        collectCorrelatedRef(current.getLimitHi(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_LIMIT;
        }
        hasCorrelation = baseline;

        for (int i = 1, n = current.getJoinModels().size(); i < n; i++) {
            IQueryModel jm = current.getJoinModels().getQuick(i);
            collectCorrelatedRef(jm.getJoinCriteria(), outerModel, lateralJoinIndex, lateralDepth, current, correlatedColumns);
        }
        if (!baseline && hasCorrelation) {
            flags |= CORRELATED_JOIN_ON;
        }

        hasCorrelation = flags != 0 || baseline;
        return flags;
    }

    // Resolves a column that a clause of layer reads, a column that the layers below it project, to the
    // column of the data source layer that they project under its name. Returns null when a layer
    // computes the column, reads another joined relation, uses a wildcard, or applies an operator whose
    // partitioning or row selection would change if equated to an outer column at dataSourceLayer.
    private CharSequence resolveToDataSourceLayer(CharSequence column, IQueryModel layer, IQueryModel dataSourceLayer) {
        if (layer.getJoinModels().size() > 1
                && (lastMasterNullingJoin(layer.getJoinModels()) > 0 || scopeRelationIndex(column, layer) != 0)) {
            return null;
        }
        for (IQueryModel m = layer.getNestedModel(); m != dataSourceLayer; m = m.getNestedModel()) {
            if (m.getLimitLo() != null
                    || m.getLimitHi() != null
                    || m.getLatestBy().size() > 0
                    || m.getSampleBy() != null
                    || m.getUnionModel() != null
                    || hasWindowColumns(m)) {
                return null;
            }
            final ObjList<QueryColumn> columns = m.getBottomUpColumns();
            if (columns.size() > 0) {
                if (hasBareWildcard(columns)) {
                    return null;
                }
                final QueryColumn projected = m.getAliasToColumnMap().get(unqualify(column));
                if (projected == null
                        || projected.getAst().type != ExpressionNode.LITERAL
                        || projected.getAst().isWildcard()) {
                    return null;
                }
                column = projected.getAst().token;
            }
            if (m.getJoinModels().size() > 1
                    && (lastMasterNullingJoin(m.getJoinModels()) > 0 || scopeRelationIndex(column, m) != 0)) {
                return null;
            }
        }
        final int dot = Chars.indexOfLastUnquoted(column, '.');
        if (dot > 0 && dataSourceLayer.getModelAliasIndex(column, 0, dot) < 0) {
            return null;
        }
        return column;
    }

    private void scanWhereForOuterRefEqualities(
            ExpressionNode node,
            CharSequence outerRefAlias,
            LowerCaseCharSequenceObjHashMap<CharSequence> result
    ) {
        sqlNodeStack.clear();
        while (node != null) {
            if (SqlKeywords.isAndKeyword(node.token)) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                final ExpressionNode outerRef = findMappedOuterRefOperand(node, outerRefAlias);
                if (outerRef != null) {
                    result.put(outerRef.token, (outerRef == node.lhs ? node.rhs : node.lhs).token);
                }
                node = sqlNodeStack.poll();
            }
        }
    }

    // Schedules a hidden column for attachLiftCarriers() that passes the column source of the FROM clause
    // scope on in the layer and reads it as ast, unless the layer has one scheduled already. The position
    // is that of the column in the query, which an error about the column points at.
    private void scheduleLiftCarrier(IQueryModel layer, CharSequence ast, CharSequence source, IQueryModel scope, int position) {
        if (!hasScheduledLiftCarrier(layer, source, scope)) {
            liftCarrierAsts.add(ast);
            liftCarrierLayers.add(layer);
            liftCarrierPositions.add(position);
            liftCarrierScopes.add(scope);
            liftCarrierSources.add(source);
        }
    }

    // Returns the index of the relation of the FROM clause scope whose column the name reads, or -1 when the
    // name has no table alias and no relation, or more than one, has a column of that name
    private int scopeRelationIndex(CharSequence name, IQueryModel scope) {
        final int dot = Chars.indexOfLastUnquoted(name, '.');
        if (dot > 0) {
            return scope.getModelAliasIndex(name, 0, dot);
        }
        final ObjList<IQueryModel> joinModels = scope.getJoinModels();
        int relation = -1;
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            if (canResolveColumn(name, joinModels.getQuick(i))) {
                if (relation > -1) {
                    return -1;
                }
                relation = i;
            }
        }
        return relation;
    }

    // TODO: when the lateral subquery has multiple join/union branches, each
    //  branch gets its own copy of __qdb_outer_ref__ via terminateHere, causing
    //  the DISTINCT subquery to execute multiple times. Like CTE, this needs a
    //  materializing RecordCursorFactory that executes once and serves multiple
    //  cursors from the cached result.
    private void setupOuterRefDataSource(
            IQueryModel outerRefSubquery,
            IQueryModel outerModel,
            ObjList<LowerCaseCharSequenceIntHashMap> corrCols
    ) throws SqlException {
        int maxIndex = -1;
        int refCount = 0;
        for (int j = 0, m = corrCols.size(); j < m; j++) {
            LowerCaseCharSequenceIntHashMap colSet = corrCols.getQuick(j);
            if (colSet != null && colSet.size() > 0) {
                maxIndex = j;
                refCount++;
            }
        }
        if (maxIndex < 0) {
            return;
        }

        if (refCount == 1) {
            IQueryModel outerJm = outerModel.getJoinModels().getQuick(maxIndex);
            IQueryModel outerRefBase = createOuterRefBase(outerJm);
            outerRefSubquery.setNestedModel(outerRefBase);
            registerDataSourceAlias(outerRefSubquery, outerRefBase, 0);
            return;
        }

        for (int i = 0, n = outerModel.getJoinModels().size(); i <= maxIndex && i < n; i++) {
            IQueryModel outerJm = outerModel.getJoinModels().getQuick(i);
            IQueryModel outerRefBase = createOuterRefBase(outerJm);
            if (outerRefSubquery.getNestedModel() == null) {
                outerRefSubquery.setNestedModel(outerRefBase);
                registerDataSourceAlias(outerRefSubquery, outerRefBase, 0);
            } else {
                IQueryModel nestedBase = outerRefSubquery.getNestedModel();
                if (outerJm.getJoinCriteria() != null) {
                    outerRefBase.setJoinType(outerJm.getJoinType());
                    outerRefBase.setJoinCriteria(
                            ExpressionNode.deepClone(expressionNodePool, outerJm.getJoinCriteria())
                    );
                } else {
                    outerRefBase.setJoinType(IQueryModel.JOIN_CROSS);
                }
                if (outerJm.getWhereClause() != null) {
                    outerRefBase.setWhereClause(
                            ExpressionNode.deepClone(expressionNodePool, outerJm.getWhereClause())
                    );
                }
                int jmIndex = nestedBase.getJoinModels().size();
                nestedBase.getJoinModels().add(outerRefBase);
                registerDataSourceAlias(nestedBase, outerRefBase, jmIndex);
            }
        }
    }

    private void splitAndPredicates(ExpressionNode expr, ObjList<ExpressionNode> result) {
        result.clear();
        sqlNodeStack.clear();
        ExpressionNode node = expr;
        while (node != null || !sqlNodeStack.isEmpty()) {
            if (node != null && SqlKeywords.isAndKeyword(node.token)) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                if (node != null) {
                    result.add(node);
                }
                node = sqlNodeStack.poll();
            }
        }
    }

    // Inserts the __qdb_outer_ref__ join model at the bottom-most data source
    // layer of the lateral subquery's nestedModel chain. pushDownOuterRefs walks
    // down the chain and calls terminateHere when it reaches a node that has a
    // table, joins, or cannot descend further. This is where the CROSS JOIN to
    // __qdb_outer_ref__ is physically attached so that correlated predicates
    // (rewritten to reference __qdb_outer_ref__ columns) can be evaluated.
    //
    //   IQueryModel chain:    SELECT → GROUP BY → [table: trades]
    //                                                ↑ terminateHere inserts here
    //   Result:              SELECT → GROUP BY → trades CROSS JOIN __qdb_outer_ref__0
    //                                            WHERE order_id = __qdb_outer_ref__0.id
    private void terminateHere(
            IQueryModel current,
            IQueryModel outerRefJoinModel,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        attachOuterRefJoin(
                current, outerRefJoinModel, outerRefInsertPos(current, depth), 1, null, outerToInnerAlias, depth
        );
    }

    // Adds the hidden columns that exposeLiftedColumn() scheduled once the rewrite is done, so that no step
    // of the rewrite takes one for a column that the query selects. Each reads its column as the FROM clause
    // of its layer names it, under the name of that column unless the layer already has a column of that
    // name. They come after the columns of the layer, so when a wildcard of the layer has a column of that
    // name, rewriteSelectClause() renames the hidden column rather than the column of the wildcard.
    private void attachLiftCarriers() throws SqlException {
        for (int i = 0, n = liftCarrierLayers.size(); i < n; i++) {
            final IQueryModel layer = liftCarrierLayers.getQuick(i);
            final QueryColumn carrier = queryColumnPool.next().of(
                    createColumnAlias(liftCarrierSources.getQuick(i), layer),
                    expressionNodePool.next().of(ExpressionNode.LITERAL, liftCarrierAsts.getQuick(i), 0, liftCarrierPositions.getQuick(i)),
                    false
            );
            carrier.setGenerated(true);
            layer.addBottomUpColumn(carrier);
        }
        liftCarrierAsts.clear();
        liftCarrierLayers.clear();
        liftCarrierPositions.clear();
        liftCarrierScopes.clear();
        liftCarrierSources.clear();
    }

    // Inserts the outer-ref join into the FROM clause of the layer at insertPos. Its criteria take the
    // conditions that read the outer row from the INNER joins from firstJoinIndex on and from the
    // WHERE clause of the layer, followed by tagCriteria, see terminateWithTaggedPrefix().
    private void attachOuterRefJoin(
            IQueryModel current,
            IQueryModel outerRefJoinModel,
            int insertPos,
            int firstJoinIndex,
            ExpressionNode tagCriteria,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            int depth
    ) {
        insertJoinModel(current, outerRefJoinModel, insertPos);
        correlatedPreds.clear();
        extractCorrelatedFromInnerJoins(current, firstJoinIndex, correlatedPreds, outerToInnerAlias, depth);
        ExpressionNode joinCrit = null;
        for (int j = 0, m = correlatedPreds.size(); j < m; j++) {
            ExpressionNode rewritten = rewriteOuterRefs(
                    correlatedPreds.getQuick(j), outerToInnerAlias, depth);
            joinCrit = joinCrit == null ? rewritten : createBinaryOp("and", joinCrit, rewritten);
        }

        ExpressionNode where = current.getWhereClause();
        if (where != null) {
            splitAndPredicates(where, innerJoinCorrelated);
            nonCorrelatedPreds.clear();
            CharSequence outerRefAlias = outerRefJoinModel.getAlias().token;
            for (int i = 0, n = innerJoinCorrelated.size(); i < n; i++) {
                ExpressionNode pred = innerJoinCorrelated.getQuick(i);
                if (hasOuterRefLiteral(pred, outerRefAlias)) {
                    joinCrit = joinCrit == null ? pred : createBinaryOp("and", joinCrit, pred);
                } else {
                    nonCorrelatedPreds.add(pred);
                }
            }
            current.setWhereClause(conjoin(nonCorrelatedPreds));
        }
        if (tagCriteria != null) {
            joinCrit = joinCrit == null ? tagCriteria : createBinaryOp("and", joinCrit, tagCriteria);
        }

        if (joinCrit != null) {
            outerRefJoinModel.setJoinCriteria(joinCrit);
            outerRefJoinModel.setJoinType(IQueryModel.JOIN_INNER);
        }
        if (outerRefJoinModel.getNestedModel() instanceof QueryModel subquery) {
            sharedModels.add(subquery);
        }
    }

    // Joins the outer-ref join to the data source layer right after its last RIGHT, FULL or SPLICE
    // join, where it sees only rows that such a join no longer NULL-extends, and returns its index.
    // The joins up to there read the outer row from the tag of the rows they join: the outer-ref
    // columns of a copy of the outer-ref join. A correlated sub-query holds a copy of its own, and the
    // method joins a copy in as a CROSS join ahead of an INNER, LEFT or FULL join that needs the tag
    // of its master rows while those rows carry none. A join equates the tags of its two sides, and
    // its rows take the tag of the side it keeps: the master's for INNER and LEFT, the slave's for
    // RIGHT, and the one that is not NULL for FULL. An ON clause reads the outer row from that tag.
    // The criteria of the outer-ref join equate its columns with the tag of the rows after the last
    // such join, after the conditions that terminateHere() gives it. See isTaggedPrefixApplicable().
    private int terminateWithTaggedPrefix(
            IQueryModel current,
            IQueryModel outerRefJoinModel,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            boolean isLeftJoin,
            IQueryModel localCountModel,
            boolean isBaseCorrelated,
            int depth
    ) throws SqlException {
        if (tagStackDepth == tagStack.size()) {
            tagStack.add(new TaggedPrefix());
        }
        // the tag of the rows joined so far, one column per outer column in the order of
        // outerToInnerAlias.keys(), empty while those rows do not read the outer row
        final TaggedPrefix prefixTag = tagStack.getQuick(tagStackDepth++);
        prefixTag.clear();
        try {
            return terminateWithTaggedPrefix0(
                    current, outerRefJoinModel, outerToInnerAlias, isLeftJoin, localCountModel, isBaseCorrelated, prefixTag, depth
            );
        } finally {
            prefixTag.clear();
            tagStackDepth--;
        }
    }

    private int terminateWithTaggedPrefix0(
            IQueryModel current,
            IQueryModel outerRefJoinModel,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            boolean isLeftJoin,
            IQueryModel localCountModel,
            boolean isBaseCorrelated,
            TaggedPrefix prefixTag,
            int depth
    ) throws SqlException {
        final ObjList<IQueryModel> joinModels = current.getJoinModels();
        int lastNullingJoin = lastMasterNullingJoin(joinModels);
        if (isBaseCorrelated) {
            // the FROM sub-query of the layer takes a copy of its own, as a correlated sub-query of a
            // join does: the layer is the first of its own join models
            final boolean isBaseFullJoinSource = hasFullJoinBeforeReset(joinModels, 1, lastNullingJoin);
            pushDownOuterRefsForJoinBranch(
                    current, current, current.getNestedModel(), outerToInnerAlias, isLeftJoin,
                    localCountModel, outerRefJoinModel, prefixTag, isBaseFullJoinSource, depth
            );
            prefixTag.set(branchTag);
        }
        for (int j = 1; j <= lastNullingJoin; j++) {
            IQueryModel jm = joinModels.getQuick(j);
            final IQueryModel nested = jm.getNestedModel();
            final boolean isNestedCorrelated = nested != null && nested.isCorrelatedAtDepth(depth);
            final boolean isOnCorrelated = jm.getJoinCriteria() != null && hasCorrelatedExprAtDepth(jm.getJoinCriteria(), depth);
            final int joinType = jm.getJoinType();
            // a RIGHT or FULL join over tagged rows keeps its slave's rows per outer row
            if (!isNestedCorrelated && !isOnCorrelated && (prefixTag.isEmpty() || !isRightOrFullJoin(joinType))) {
                continue;
            }
            final boolean isMasterTagRequired = switch (joinType) {
                case IQueryModel.JOIN_RIGHT_OUTER -> false;
                // a correlated scalar-aggregate INNER/CROSS branch self-compensates inside its own
                // wrapper (driverCopy LEFT OUTER JOIN s_inner) and keeps its INNER/CROSS join type,
                // so it is never NULL-extended before later joins and can serve as master tag
                case IQueryModel.JOIN_INNER, IQueryModel.JOIN_CROSS -> !isNestedCorrelated;
                default -> true;
            };
            if (isMasterTagRequired && prefixTag.isEmpty()) {
                final IQueryModel copy = cloneOuterRef(outerRefJoinModel);
                // the rows of a RIGHT or FULL join after the copy take the tag of the side the join
                // keeps, so their order as written is exact
                copy.setOuterRefJoinChecked(true);
                excludeGeneratedColumnsFromWildcard(copy.getNestedModel());
                copy.getNestedModel().setOuterRefWildcardExcluded(true);
                insertJoinModel(current, copy, j);
                collectCopyTag(copy.getAlias().token, copy.getAlias().token, outerToInnerAlias, branchTag);
                prefixTag.set(branchTag);
                j++;
                lastNullingJoin++;
            }
            final boolean isBranchFullJoinSource = joinType == IQueryModel.JOIN_FULL_OUTER
                    || ((isRightOrFullJoin(joinType) || prefixTag.isEmpty())
                    && hasFullJoinBeforeReset(joinModels, j + 1, lastNullingJoin));
            if (isNestedCorrelated) {
                pushDownOuterRefsForJoinBranch(
                        current, jm, nested, outerToInnerAlias, isLeftJoin, localCountModel,
                        outerRefJoinModel, prefixTag, isBranchFullJoinSource, depth
                );
            } else if (isRightOrFullJoin(joinType)) {
                jm = wrapWithOuterRefCopy(current, j, outerRefJoinModel, outerToInnerAlias, branchTag);
                final ExpressionNode tagAlign = alignToTaggedPrefix(branchTag, prefixTag);
                if (tagAlign != null) {
                    final ExpressionNode criteria = jm.getJoinCriteria();
                    jm.setJoinCriteria(criteria == null ? tagAlign : createBinaryOp("and", criteria, tagAlign));
                }
            } else {
                branchTag.clear();
            }
            if (isOnCorrelated) {
                // A tagged slave holds the tag of the master rows that the join matches it to, and
                // every FULL join collapses its prefix tag into a single coalesced column tuple.
                final ObjList<ExpressionNode> onTag = branchTag.size() > 0 ? branchTag : prefixTag.singleBranchCols();
                tagAliasMap.clear();
                final ObjList<CharSequence> keys = outerToInnerAlias.keys();
                for (int i = 0, t = 0, n = keys.size(); i < n; i++) {
                    final CharSequence key = keys.getQuick(i);
                    if (key != null) {
                        tagAliasMap.put(key, onTag.getQuick(t++).token);
                    }
                }
                jm.setJoinCriteria(rewriteOuterRefs(jm.getJoinCriteria(), tagAliasMap, depth));
            }
            switch (joinType) {
                case IQueryModel.JOIN_RIGHT_OUTER -> prefixTag.set(branchTag);
                case IQueryModel.JOIN_FULL_OUTER -> {
                    final ObjList<ExpressionNode> masterTagCols = prefixTag.singleBranchCols();
                    assert masterTagCols.size() == branchTag.size();
                    final CharSequence jmName = jm.getName();
                    for (int t = 0, tn = masterTagCols.size(); t < tn; t++) {
                        characterStore.newEntry();
                        characterStore.put(FULL_JOIN_TAG_PREFIX).put(fullTagId++);
                        final CharSequence tagName = characterStore.toImmutable();
                        jm.addFullJoinCoalescedTag(
                                tagName,
                                ExpressionNode.deepClone(expressionNodePool, masterTagCols.getQuick(t)),
                                ExpressionNode.deepClone(expressionNodePool, branchTag.getQuick(t))
                        );
                        final CharSequence qualifiedTag = qualifyWithAlias(jmName, tagName);
                        branchTag.setQuick(t, expressionNodePool.next().of(ExpressionNode.LITERAL, qualifiedTag, 0, 0));
                    }
                    prefixTag.set(branchTag);
                }
                default -> {
                    if (prefixTag.isEmpty()) {
                        prefixTag.set(branchTag);
                    }
                }
            }
        }

        outerRefTagCols.clear();
        if (!prefixTag.isEmpty()) {
            final ObjList<CharSequence> keys = outerToInnerAlias.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                final CharSequence key = keys.getQuick(i);
                if (key != null) {
                    outerRefTagCols.add(expressionNodePool.next().of(
                            ExpressionNode.LITERAL, outerToInnerAlias.get(key), 0, 0
                    ));
                }
            }
        }
        final ExpressionNode tagCriteria = alignToTaggedPrefix(outerRefTagCols, prefixTag);
        // The first reference to a shared sub-query in the FROM clauses, as the optimiser walks them,
        // must be the sub-query itself, see SqlOptimiser.rewriteSelectClause(). A copy ahead of the
        // outer-ref join took it, so the join reads it through a wrapper, which also leaves the
        // sub-query in place when Pass 3 removes the join.
        if (outerRefJoinModel.getNestedModel() instanceof QueryModel subquery && sharedModels.contains(subquery)) {
            outerRefJoinModel.setNestedModel(createSharedRef(subquery));
        }
        final int outerRefIndex = lastNullingJoin + 1;
        attachOuterRefJoin(current, outerRefJoinModel, outerRefIndex, outerRefIndex + 1, tagCriteria, outerToInnerAlias, depth);
        return outerRefIndex;
    }

    private void transferCountTemplates(IQueryModel target, ExpressionNode joinAlias, int base) {
        if (target != null) {
            for (int i = base, n = templateBuffer.size(); i < n; i++) {
                QueryColumn template = templateBuffer.getQuick(i);
                if (joinAlias != null && !Chars.startsWith(template.getAlias(), LATERAL_COUNT_MARKER_PREFIX)) {
                    characterStore.newEntry();
                    characterStore.put(joinAlias.token).put('.').put(template.getAlias());
                    CharSequence qualifiedName = characterStore.toImmutable();
                    qualifyTemplateSelfRefs(template.getAst(), template.getAlias(), qualifiedName);
                    template.of(qualifiedName, template.getAst());
                }
                target.addLateralCountTemplate(template);
            }
        }
        templateBuffer.setPos(base);
    }

    // Returns the alias of the column of the producer, or of the first layer below it that has a
    // projection, that reads the column source of the FROM clause scope. It prefers a column that the query
    // selects under the name of the source column, then any other column that the query selects, then a
    // column that the rewrite added: when the projection of the query passes the column on, the hidden
    // column of attachLiftCarriers() stays unread, and propagateTopDownColumns() drops it.
    private CharSequence traceLiftedColumn(IQueryModel producer, CharSequence source, IQueryModel scope, int position) throws SqlException {
        final IQueryModel m = projectionLayer(producer, scope);
        // exposeLiftedColumn() made a layer with a projection pass the column on
        assert m != scope;
        // a layer without a projection that joins relations passes on the columns of its first relation, whose
        // alias tells them apart from the columns of the others
        ExpressionNode qualifier = null;
        for (IQueryModel f = producer; f != m; f = f.getNestedModel()) {
            if (f.getJoinModels().size() > 1) {
                qualifier = f.getAlias();
            }
        }
        final CharSequence sourceName = unqualify(source);
        CharSequence name = null;
        int bestRank = Integer.MAX_VALUE;
        final ObjList<QueryColumn> columns = m.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode ast = column.getAst();
            // rewriteSelectClause() expanded the wildcards of the layer
            if (ast.type == ExpressionNode.LITERAL && isReadOfLiftedSource(ast.token, m.getNestedModel(), source, scope)) {
                final int rank = (column.isGenerated() ? 2 : 0) + (Chars.equalsIgnoreCase(column.getAlias(), sourceName) ? 0 : 1);
                if (rank < bestRank) {
                    name = column.getAlias();
                    bestRank = rank;
                }
            }
        }
        if (name == null) {
            // exposeLiftedColumn() made the layers pass the column on, so this fails closed rather than read
            // another column
            throw SqlException.position(position).put("LATERAL sub-query cannot pass a column on to its join");
        }
        return qualifier == null ? name : qualifyWithAlias(qualifier.token, name);
    }

    private boolean truthIntervalOf(ExpressionNode pred, IQueryModel layer, int depth, boolean negated) {
        if (pred == null || depth > 24) {
            return false;
        }
        final CharSequence token = pred.token;
        final boolean isAnd = SqlKeywords.isAndKeyword(token);
        if (isAnd || SqlKeywords.isOrKeyword(token)) {
            if (!truthIntervalOf(pred.lhs, layer, depth + 1, negated)) {
                return false;
            }
            final long aLo = truthLo;
            final long aHi = truthHi;
            if (!truthIntervalOf(pred.rhs, layer, depth + 1, negated)) {
                return false;
            }
            // negation swaps the connective, so AND under a NOT unions instead
            if (isAnd != negated) {
                truthLo = Math.max(aLo, truthLo);
                truthHi = Math.min(aHi, truthHi);
                return true;
            }
            return unionInterval(aLo, aHi, truthLo, truthHi);
        }
        if (SqlKeywords.isNotKeyword(token)) {
            return truthIntervalOf(pred.rhs != null ? pred.rhs : pred.lhs, layer, depth + 1, !negated);
        }
        if (pred.type == ExpressionNode.CONSTANT) {
            if (SqlKeywords.isTrueKeyword(token)) {
                return constantTruth(!negated);
            }
            return SqlKeywords.isFalseKeyword(token) && constantTruth(negated);
        }

        int op = comparisonOp(token);
        if (op == CMP_NONE) {
            return false;
        }
        final boolean lhsIsCount = isScalarCountRef(pred.lhs, layer);
        final boolean rhsIsCount = isScalarCountRef(pred.rhs, layer);
        final long lhsConst = constOperand(pred.lhs);
        final long rhsConst = constOperand(pred.rhs);
        if (negated) {
            op = negateComparison(op);
        }
        if (lhsIsCount == rhsIsCount) {
            // both sides constant folds to a verdict; anything else is undecidable
            if (lhsIsCount || lhsConst == LIMIT_NOT_CONSTANT || rhsConst == LIMIT_NOT_CONSTANT) {
                return false;
            }
            return constantTruth(compare(op, lhsConst, rhsConst));
        }
        final long k = lhsIsCount ? rhsConst : lhsConst;
        if (k == LIMIT_NOT_CONSTANT) {
            return false;
        }
        if (rhsIsCount) {
            // normalise to `count OP constant`
            op = flipComparison(op);
        }
        return countIntervalFor(op, k);
    }

    private void tryEliminateOuterRef(
            IQueryModel selectModel,
            IQueryModel joinLayer,
            IQueryModel joinModel,
            CharSequence outerRefAlias
    ) throws SqlException {
        IQueryModel topInner = joinModel.getNestedModel();
        CharSequence lateralAlias = joinModel.getAlias() != null
                ? joinModel.getAlias().token : null;
        IQueryModel check = topInner;
        while (check != null) {
            if (check.getUnionModel() != null) {
                return;
            }
            check = check.getNestedModel();
        }

        tryEliminateOuterRefInBranch(topInner, selectModel, joinLayer, joinModel, lateralAlias, outerRefAlias);
    }

    private void tryEliminateOuterRefInBranch(
            IQueryModel branchTop,
            IQueryModel selectModel,
            IQueryModel joinLayer,
            IQueryModel joinModel,
            CharSequence lateralAlias,
            CharSequence outerRefAlias
    ) throws SqlException {
        IQueryModel dataSourceLayer = null;
        int outerRefJmIndex = -1;
        IQueryModel current = branchTop;
        while (current != null) {
            for (int j = 1, jn = current.getJoinModels().size(); j < jn; j++) {
                IQueryModel jm = current.getJoinModels().getQuick(j);
                if (jm.getAlias() != null
                        && Chars.equalsIgnoreCase(jm.getAlias().token, outerRefAlias)) {
                    dataSourceLayer = current;
                    outerRefJmIndex = j;
                    break;
                }
            }
            if (dataSourceLayer != null) {
                break;
            }
            current = current.getNestedModel();
        }
        if (outerRefJmIndex < 0) {
            return;
        }

        IQueryModel outerRefJm = dataSourceLayer.getJoinModels().getQuick(outerRefJmIndex);
        outerToInnerAlias.clear();
        ExpressionNode joinCrit = outerRefJm.getJoinCriteria();

        if (dataSourceLayer.getWhereClause() != null) {
            scanWhereForOuterRefEqualities(dataSourceLayer.getWhereClause(), outerRefAlias, outerToInnerAlias);
        }
        if (joinCrit != null) {
            scanWhereForOuterRefEqualities(joinCrit, outerRefAlias, outerToInnerAlias);
        }
        current = branchTop;
        while (current != null && current != dataSourceLayer) {
            ExpressionNode where = current.getWhereClause();
            if (where != null) {
                // the WHERE clause of a layer above the data source layer reads the columns that
                // the layers below it project, which the rewrite below needs as columns of the
                // data source layer
                layerEqualities.clear();
                scanWhereForOuterRefEqualities(where, outerRefAlias, layerEqualities);
                final ObjList<CharSequence> keys = layerEqualities.keys();
                for (int k = 0, kn = keys.size(); k < kn; k++) {
                    final CharSequence key = keys.getQuick(k);
                    if (outerToInnerAlias.excludes(key)) {
                        final CharSequence column = resolveToDataSourceLayer(layerEqualities.get(key), current, dataSourceLayer);
                        if (column != null) {
                            outerToInnerAlias.put(key, column);
                        }
                    }
                }
            }
            current = current.getNestedModel();
        }
        if (outerToInnerAlias.size() == 0 && joinModel != null) {
            return;
        }
        IQueryModel outerRefSubquery = outerRefJm.getNestedModel();
        ObjList<QueryColumn> outerRefCols = outerRefSubquery.getBottomUpColumns();
        boolean isAllEqualities = true;
        for (int j = 0, sz = outerRefCols.size(); j < sz; j++) {
            if (outerToInnerAlias.get(outerRefCols.getQuick(j).getAlias()) == null) {
                isAllEqualities = false;
                break;
            }
        }

        // An inner lateral join turns its criteria into a filter after the join. An outer one
        // evaluates them inside the join, which supports no sub-query there, so a conjunct that
        // holds one cannot move into its criteria.
        final boolean isOnInsideJoin = joinModel != null
                && joinModel.getJoinType() != IQueryModel.JOIN_INNER
                && joinModel.getJoinType() != IQueryModel.JOIN_CROSS;
        // A copy whose columns the joins after its sub-query read as a tag stays whole: Pass 3 can
        // replace those columns only by inner columns that equal them. So does the copy that
        // pushDownPerSidePush() joins into the only branch of a body that takes one, which is the only
        // source of the outer row in the body: the lateral join reads all of its columns.
        if (!isAllEqualities
                && (isComplexChain(branchTop, dataSourceLayer, outerRefAlias, outerToInnerAlias)
                || (isOnInsideJoin && hasCorrelatedSubQuery(branchTop, dataSourceLayer, joinCrit, outerRefAlias))
                || isTagSourceOuterRefJoin(outerRefJm)
                || isPerSideOuterRefJoin(outerRefJm))) {
            return;
        }
        if (isFullJoinTagSourceOuterRefJoin(outerRefJm)
                && !canEliminateFullJoinTagSource(outerRefJm, dataSourceLayer, outerRefCols)) {
            return;
        }
        // With every outer-ref column equal to an inner column, the rewrite below removes the
        // outer-ref join together with its criteria, and the lateral join enforces only those
        // equalities. Every other conjunct of the criteria moves into the criteria of the lateral
        // join, where it reads the outer columns themselves. That holds the rows of a body that only
        // filters and projects; any other body keeps the outer-ref join, which applies the
        // conjuncts before its GROUP BY, LIMIT and the like, and so does a conjunct that cannot
        // move into the criteria of the lateral join.
        ExpressionNode residualCriteria = null;
        if (isAllEqualities && joinModel != null && joinCrit != null) {
            collectResidualConjuncts(joinCrit, outerRefAlias, dataSourceLayer, residualConjuncts);
            if (residualConjuncts.size() > 0) {
                if (!isMainOuterRefJoin(outerRefJm) || isTagSourceOuterRefJoin(outerRefJm)) {
                    // A copy in a join branch (or a tag-source join inside a copy wrapper) stays:
                    // its conjuncts read the outer row of a lateral join whose outer-ref join need
                    // not be ahead of joinModel, or present at all.
                    return;
                }
                if (isComplexChain(branchTop, dataSourceLayer, outerRefAlias, outerToInnerAlias)
                        || (isOnInsideJoin && hasSubQuery(joinCrit))) {
                    return;
                }
                residualCriteria = rebuildOnFromOuterRefCriteria(
                        residualConjuncts, outerRefAlias, outerRefCols, branchTop, dataSourceLayer, lateralAlias
                );
            }
        }

        ExpressionNode simpleChainCriteria = null;
        ExpressionNode liftedJoinCriteria = null;
        if (!isAllEqualities) {
            if ((selectModel != null
                    && hasLiftableOuterRefProjection(branchTop, outerRefAlias)
                    && (isLateralOutputNullable(joinLayer, joinModel, selectModel)
                    || hasOrderByConflictWithLiftedProjection(branchTop, outerRefAlias)))
                    || hasSiblingSelectAliasConflict(branchTop, outerRefAlias)) {
                return;
            }
            if (joinModel != null) {
                // The criteria of joinModel keep their conjuncts, see liftJoinCriteria(), which keeps a
                // bare name that another relation has as well, so the outer-ref join stays for criteria
                // that read a lifted column of the branch under such a name.
                if (hasAmbiguousLiftedColumnRef(joinModel.getJoinCriteria(), branchTop, joinLayer, joinModel, outerRefAlias)
                        || hasUnliftableUpperWhere(branchTop, dataSourceLayer, outerRefAlias)) {
                    return;
                }
                // lifted while the columns of the branch still read the outer-ref join
                liftedJoinCriteria = liftJoinCriteria(joinLayer, joinModel, branchTop, outerRefAlias, outerRefCols, lateralAlias);
                if (joinCrit != null) {
                    splitAndPredicates(joinCrit, correlatedPreds);
                    simpleChainCriteria = rebuildOnFromOuterRefCriteria(
                            correlatedPreds, outerRefAlias, outerRefCols, branchTop, dataSourceLayer, lateralAlias
                    );
                }
                current = branchTop;
                while (current != null && current != dataSourceLayer) {
                    ExpressionNode where = current.getWhereClause();
                    if (where != null) {
                        splitAndPredicates(where, innerJoinNonCorrelated);
                        correlatedPreds.clear();
                        ExpressionNode remaining = null;
                        for (int j = 0, sz = innerJoinNonCorrelated.size(); j < sz; j++) {
                            ExpressionNode pred = innerJoinNonCorrelated.getQuick(j);
                            if (hasOuterRefLiteral(pred, outerRefAlias)) {
                                correlatedPreds.add(pred);
                            } else {
                                remaining = remaining == null ? pred : createBinaryOp("and", remaining, pred);
                            }
                        }
                        if (correlatedPreds.size() > 0) {
                            current.setWhereClause(remaining);
                            ExpressionNode liftedWhere = rebuildOnFromOuterRefCriteria(
                                    correlatedPreds, outerRefAlias, outerRefCols, branchTop, current, lateralAlias
                            );
                            simpleChainCriteria = simpleChainCriteria == null
                                    ? liftedWhere
                                    : createBinaryOp("and", simpleChainCriteria, liftedWhere);
                        }
                    }
                    current = current.getNestedModel();
                }
            }
            if (selectModel != null) {
                liftOuterRefExpressions(branchTop, selectModel, joinLayer, outerRefAlias, outerRefCols, lateralAlias);
            }
        }

        IQueryModel levelAboveDS = null;
        current = branchTop;
        while (current != null && current != dataSourceLayer) {
            if (current.getNestedModel() == dataSourceLayer) {
                levelAboveDS = current;
            }
            current = current.getNestedModel();
        }

        rewriteOuterRefColumns(dataSourceLayer, outerRefAlias, outerToInnerAlias);
        rewriteOuterRefsInModelClauses(dataSourceLayer, outerToInnerAlias);
        if (levelAboveDS != null) {
            rewriteOuterRefColumns(levelAboveDS, outerRefAlias, outerToInnerAlias);
            rewriteOuterRefsInModelClauses(levelAboveDS, outerToInnerAlias);
        }

        current = branchTop;
        while (current != null && current != levelAboveDS && current != dataSourceLayer) {
            rewriteUpperLayerOuterRefs(current, outerRefAlias, outerRefCols, dataSourceLayer, outerRefJmIndex);
            current = current.getNestedModel();
        }
        if (joinModel != null && !isAllEqualities) {
            // the equalities that give the outer-ref columns their inner equivalents are among the conjuncts
            // that simpleChainCriteria lifts
            assert simpleChainCriteria != null;
            joinModel.setJoinCriteria(liftedJoinCriteria == null
                    ? simpleChainCriteria
                    : createBinaryOp("and", simpleChainCriteria, liftedJoinCriteria));
        }
        if (residualCriteria != null) {
            final ExpressionNode criteria = joinModel.getJoinCriteria();
            joinModel.setJoinCriteria(criteria == null ? residualCriteria : createBinaryOp("and", criteria, residualCriteria));
        }
        if (residualCriteria != null || !isAllEqualities) {
            // the lifted criteria read the columns of the body through binding placeholders
            liftBindingJoinModels.add(joinModel);
        }

        ObjList<QueryColumn> branchTopCols = branchTop.getBottomUpColumns();
        final IQueryModel branchBelow = branchTop.getNestedModel();
        if (branchTopCols.size() > 0 && expandsOuterRefPath(branchTopCols, branchBelow, dataSourceLayer, outerRefJmIndex)) {
            for (int j = 0, sz = outerRefCols.size(); j < sz; j++) {
                CharSequence colAlias = outerRefCols.getQuick(j).getAlias();
                if (branchTop.getAliasToColumnMap().excludes(colAlias)) {
                    CharSequence innerEquiv = outerToInnerAlias.get(colAlias);
                    if (innerEquiv == null) {
                        continue;
                    }
                    // The layer below reads the inner equivalent by the name of the outer-ref column
                    // when a layer down to the data source layer projects the column under it.
                    // Otherwise the layers below pass the inner equivalent on under a name that only
                    // rewriteSelectClause() settles, as wildcards of relations that share column names
                    // rename their columns, see exposeLiftedColumn().
                    final CharSequence astToken;
                    if (branchBelow == dataSourceLayer) {
                        astToken = innerEquiv;
                    } else {
                        final int vis = outerRefVisibilityBelow(colAlias, branchBelow, dataSourceLayer, outerRefJmIndex, true);
                        if (vis == OUTER_REF_VISIBLE_PROJECTED) {
                            astToken = colAlias;
                        } else if (vis == OUTER_REF_HIDDEN_BELOW) {
                            // An intermediate layer below branchTop dropped or hid colAlias
                            // (e.g. ensureBaseTagColumn() consumed below a FULL JOIN or explicit
                            // projection); branchTop's wildcard never exported colAlias.
                            continue;
                        } else {
                            final int bindingId = newLiftBinding(innerEquiv, dataSourceLayer);
                            exposeLiftedColumn(branchBelow, innerEquiv, dataSourceLayer, bindingId, 0);
                            astToken = liftBindingToken(bindingId);
                        }
                    }
                    ExpressionNode ref = expressionNodePool.next().of(
                            ExpressionNode.LITERAL, astToken, 0, 0
                    );
                    final QueryColumn reexported = queryColumnPool.next().of(colAlias, ref, false);
                    reexported.setGenerated(true);
                    branchTop.addBottomUpColumn(reexported);
                }
            }
        }

        dataSourceLayer.getJoinModels().remove(outerRefJmIndex);
        dataSourceLayer.getModelAliasIndexes().remove(outerRefAlias);
        // Update alias indices for models shifted down by the removal
        ObjList<IQueryModel> remainingJoins = dataSourceLayer.getJoinModels();
        LowerCaseCharSequenceIntHashMap aliasIdx = dataSourceLayer.getModelAliasIndexes();
        for (int si = outerRefJmIndex, sn = remainingJoins.size(); si < sn; si++) {
            IQueryModel shifted = remainingJoins.getQuick(si);
            ExpressionNode shiftedAlias = shifted.getAlias() != null ? shifted.getAlias() : shifted.getTableNameExpr();
            if (shiftedAlias != null) {
                aliasIdx.put(shiftedAlias.token, si);
            }
        }
    }

    // Pass 3: top-down traversal. Scans join models for __qdb_outer_ref__ data
    // sources and attempts to eliminate them. Uses the alignment join criteria
    // (e.g. sub.order_id = o.id) to build an alias mapping, then replaces all
    // __qdb_outer_ref__ column references with their inner equivalents and removes
    // the __qdb_outer_ref__ join model from the tree. This converts the decorrelated
    // plan back to a simple join without the synthetic outer-ref data source.
    private void tryEliminateOuterRefs(IQueryModel model, IQueryModel parent) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        tryEliminateOuterRefs(model.getUnionModel(), null);
        for (int i = 0, n = model.getJoinModels().size(); i < n; i++) {
            IQueryModel jm = model.getJoinModels().getQuick(i);
            IQueryModel nested = jm.getNestedModel();
            if (nested != null
                    && !(nested instanceof QueryModelWrapper)
                    && (jm.getAlias() == null || !Chars.startsWith(jm.getAlias().token, OUTER_REF_PREFIX))) {
                tryEliminateOuterRefs(nested, i == 0 ? model : null);
                if (i > 0) {
                    outerCols.clear();
                    collectOuterRefAliases(nested, outerCols);
                    for (int oi = 0, on = outerCols.size(); oi < on; oi++) {
                        CharSequence outerRefAlias = outerCols.getQuick(oi).token;
                        IQueryModel selectModel = (model.getBottomUpColumns().size() > 0 || parent == null)
                                ? model : parent;
                        tryEliminateOuterRef(selectModel, model, jm, outerRefAlias);
                    }
                }
            }
        }
    }

    private void unionColumnEqualities(IQueryModel layer, ExpressionNode node) {
        if (node == null) {
            return;
        }
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == ExpressionNode.OPERATION && SqlKeywords.isAndKeyword(node.token)) {
                assert node.lhs != null && node.rhs != null;
                sqlNodeStack.push(node.rhs);
                node = node.lhs;
            } else {
                if (Chars.equals(node.token, "=")
                        && isSimpleColumnRef(node.lhs)
                        && isSimpleColumnRef(node.rhs)
                        && !Chars.equalsIgnoreCase(node.lhs.token, node.rhs.token)) {
                    equatedColumnScans++;
                    final int lhsType = getInnerTableColumnType(layer, node.lhs);
                    if (lhsType >= 0 && getInnerTableColumnType(layer, node.rhs) == lhsType) {
                        unionEquatedColumns(
                                getOrAddEquatedColumnId(node.lhs.token),
                                getOrAddEquatedColumnId(node.rhs.token)
                        );
                    }
                }
                node = sqlNodeStack.poll();
            }
        }
    }

    private void unionEquatedColumns(int a, int b) {
        int ra = findEquatedColumnRoot(a);
        int rb = findEquatedColumnRoot(b);
        if (ra == rb) {
            return;
        }
        final int sizeA = equatedColumnParents.getQuick(ra);
        final int sizeB = equatedColumnParents.getQuick(rb);
        if (sizeA > sizeB) {
            final int tmp = ra;
            ra = rb;
            rb = tmp;
        }
        equatedColumnParents.setQuick(ra, sizeA + sizeB);
        equatedColumnParents.setQuick(rb, ra);
    }

    // Two intervals only union back into one when they overlap or abut; a gap
    // between them cannot be described here and ends the analysis.
    private boolean unionInterval(long aLo, long aHi, long bLo, long bHi) {
        if (aLo > aHi) {
            truthLo = bLo;
            truthHi = bHi;
            return true;
        }
        if (bLo > bHi) {
            truthLo = aLo;
            truthHi = aHi;
            return true;
        }
        if (aLo > bLo) {
            // order so the lower-starting interval is first
            final long tLo = aLo;
            final long tHi = aHi;
            aLo = bLo;
            aHi = bHi;
            bLo = tLo;
            bHi = tHi;
        }
        if (aHi != Long.MAX_VALUE && aHi + 1 < bLo) {
            return false;
        }
        truthLo = aLo;
        truthHi = Math.max(aHi, bHi);
        return true;
    }

    // Wraps a correlated set-operation branch whose top projection contains a wildcard so its
    // user columns expand without inner generated keys and the current depth's outer-ref key
    // columns appear strictly at the end in outerToInnerAlias.keys() order.
    private IQueryModel wrapCorrelatedSetOpBranch(
            IQueryModel decorrelated,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) throws SqlException {
        final IQueryModel flatWrapper = queryModelPool.next();
        flatWrapper.setNestedModel(decorrelated);
        flatWrapper.setNestedModelIsSubQuery(true);

        final IQueryModel wrapper = queryModelPool.next();
        wrapper.setNestedModel(flatWrapper);
        wrapper.setNestedModelIsSubQuery(true);
        wrapper.addBottomUpColumn(queryColumnPool.next().of(
                "*", expressionNodePool.next().of(ExpressionNode.LITERAL, "*", 0, decorrelated.getModelPosition())
        ));
        appendSetOpProjectedKeys(wrapper, decorrelated, outerToInnerAlias);
        excludeGeneratedColumnsFromWildcard(decorrelated);
        decorrelated.setOuterRefWildcardExcluded(true);
        correlatedSetOpWrappers.add(wrapper);
        return wrapper;
    }

    private ExpressionNode wrapRuntimeLimit(ExpressionNode limit) {
        if (limit == null || constLimitValue(limit) != LIMIT_NOT_CONSTANT) {
            return limit;
        }
        ExpressionNode wrapped = expressionNodePool.next().of(
                ExpressionNode.FUNCTION, "__lateral_limit", 0, limit.position
        );
        wrapped.paramCount = 1;
        wrapped.rhs = limit;
        return wrapped;
    }

    // Wraps an uncorrelated set-operation branch in a CROSS JOIN with the shared outer-ref
    // driver so the branch executes unmodified once per distinct outer key, preserving empty-input
    // scalar aggregates, tableless constants, LIMIT, and outer joins.
    private IQueryModel wrapUncorrelatedSetOpBranch(
            IQueryModel branch,
            IQueryModel driver,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias
    ) throws SqlException {
        final CharacterStoreEntry branchAliasEntry = characterStore.newEntry();
        branchAliasEntry.put(RELATION_ALIAS_PREFIX).put(outerRefId++);
        final ExpressionNode branchAlias = expressionNodePool.next().of(
                ExpressionNode.LITERAL, branchAliasEntry.toImmutable(), 0, branch.getModelPosition()
        );

        final IQueryModel branchJoin = queryModelPool.next();
        branchJoin.setAlias(branchAlias);
        branchJoin.addModelAliasIndex(branchAlias, 0);
        branchJoin.setJoinType(IQueryModel.JOIN_CROSS);
        branchJoin.setNestedModel(branch);
        branchJoin.setNestedModelIsSubQuery(true);

        final IQueryModel from = queryModelPool.next();
        from.setNestedModel(driver.getNestedModel());
        from.setNestedModelIsSubQuery(true);
        from.setAlias(driver.getAlias());
        from.addModelAliasIndex(driver.getAlias(), 0);
        from.getJoinModels().add(branchJoin);
        registerDataSourceAlias(from, branchJoin, 1);

        final IQueryModel wrapper = queryModelPool.next();
        wrapper.setNestedModel(from);
        if (branch.isOuterRefWildcardExcluded()) {
            branch.setOuterRefWildcardExcluded(false);
            restoreGeneratedColumnsInWildcard(branch);
            wrapper.setOuterRefWildcardExcluded(true);
        }
        final CharacterStoreEntry wildcard = characterStore.newEntry();
        wildcard.put(branchAlias.token).put(".*");
        wrapper.addBottomUpColumn(queryColumnPool.next().of(
                "*", expressionNodePool.next().of(ExpressionNode.LITERAL, wildcard.toImmutable(), 0, branch.getModelPosition())
        ));
        final CharSequence driverAlias = driver.getAlias().token;
        final ObjList<CharSequence> keys = outerToInnerAlias.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final CharSequence colAlias = outerToInnerAlias.get(keys.getQuick(i));
            final QueryColumn column = queryColumnPool.next().of(
                    colAlias,
                    expressionNodePool.next().of(ExpressionNode.LITERAL, qualifyWithAlias(driverAlias, colAlias), 0, 0),
                    true
            );
            column.setGenerated(true);
            wrapper.addBottomUpColumn(column);
        }
        uncorrelatedSetOpWrappers.add(wrapper);
        return wrapper;
    }

    // Replaces the relation at index of the layer by a sub-query that joins it to a copy of the
    // outer-ref join, so that its rows come once per outer row and carry it: the slave of a RIGHT or
    // FULL join that terminateWithTaggedPrefix() tags keeps its rows per outer row. The sub-query takes
    // the relation's name, join type and ON clause, so the clauses of the layer read it as they read
    // the relation; inside it, the copy is the data source and the relation follows it as a CROSS
    // join, as it is otherwise. Returns the join model of the sub-query and leaves the copy's columns,
    // as the layer reads them, in tag, one per outer column in the order of outerToInnerAlias.keys().
    private IQueryModel wrapWithOuterRefCopy(
            IQueryModel layer,
            int index,
            IQueryModel outerRefJoinModel,
            LowerCaseCharSequenceObjHashMap<CharSequence> outerToInnerAlias,
            ObjList<ExpressionNode> tag
    ) throws SqlException {
        final IQueryModel relation = layer.getJoinModels().getQuick(index);
        final ExpressionNode relationAlias = wrapAlias(relation);
        final ExpressionNode alias;
        if (relationAlias != null) {
            alias = ExpressionNode.deepClone(expressionNodePool, relationAlias);
        } else {
            // a relation without a name, such as a table function, has columns that the clauses of
            // the layer read without a qualifier, so any name serves the sub-query, whose wildcard
            // reads the relation by it
            final CharacterStoreEntry name = characterStore.newEntry();
            name.put(RELATION_ALIAS_PREFIX).put(outerRefId++);
            alias = expressionNodePool.next().of(ExpressionNode.LITERAL, name.toImmutable(), 0, relation.getModelPosition());
            relation.setAlias(ExpressionNode.deepClone(expressionNodePool, alias));
        }
        final IQueryModel copy = cloneOuterRef(outerRefJoinModel);
        final CharSequence copyAlias = copy.getAlias().token;
        if (isOuterRefCopyWrapper(relation)) {
            // A lateral join nested in the body wrapped the relation for its own outer row already.
            // The sub-query joins the copy of this outer row as well, so that its rows come once per
            // pair of outer rows; a second sub-query around it would leave out the columns of the
            // first copy, which its wildcard does not pass on.
            final IQueryModel select = relation.getNestedModel();
            final IQueryModel from = select.getNestedModel();
            final int copyIndex = from.getJoinModels().size();
            from.getJoinModels().add(copy);
            registerDataSourceAlias(from, copy, copyIndex);
            addCopyColumns(select, copyAlias, outerToInnerAlias);
            collectCopyTag(alias.token, copyAlias, outerToInnerAlias, tag);
            return relation;
        }

        // the FROM clause of the sub-query: the copy, and the relation CROSS joined to it
        final IQueryModel from = queryModelPool.next();
        from.setNestedModel(copy.getNestedModel());
        from.setNestedModelIsSubQuery(true);
        from.setAlias(copy.getAlias());
        from.addModelAliasIndex(copy.getAlias(), 0);
        // The sub-query projects the relation's columns, and the copy's, which a wildcard over the
        // sub-query leaves out, as a wildcard over the lateral body leaves out its outer-ref columns.
        // The optimiser gives the join model of a sub-query the columns of its projection, which it
        // resolves against the model below the projection.
        final IQueryModel wrapper = queryModelPool.next();
        wrapper.setNestedModel(from);
        final CharacterStoreEntry wildcard = characterStore.newEntry();
        wildcard.put(alias.token).put(".*");
        wrapper.addBottomUpColumn(queryColumnPool.next().of(
                "*", expressionNodePool.next().of(ExpressionNode.LITERAL, wildcard.toImmutable(), 0, relation.getModelPosition())
        ));
        addCopyColumns(wrapper, copyAlias, outerToInnerAlias);
        wrapper.setOuterRefWildcardExcluded(true);

        final IQueryModel joinModel = queryModelPool.next();
        joinModel.setAlias(alias);
        joinModel.addModelAliasIndex(alias, 0);
        joinModel.setJoinType(relation.getJoinType());
        joinModel.setJoinCriteria(relation.getJoinCriteria());
        joinModel.setJoinKeywordPosition(relation.getJoinKeywordPosition());
        joinModel.setModelPosition(relation.getModelPosition());
        joinModel.setNestedModel(wrapper);
        joinModel.setNestedModelIsSubQuery(true);

        if (relation.hasFullJoinCoalescedTags()) {
            // Move depth-N FULL JOIN coalesced tags onto joinModel and clear them from relation
            // (which stays live inside `from` as JOIN_CROSS).
            joinModel.moveFullJoinCoalescedTagsFrom(relation);
        }
        if (relation.getNestedModel() != null) {
            // Forward any inner-depth __qdb_outer_ref__* or lower-level __qdb_full_tag__* columns
            // exported by `relation` under their exact original names with includeIntoWildcard = false
            // so `wrapper`'s `alias.*` never drops inner tag columns whose source join Pass 3 later
            // replaces with an includeIntoWildcard = false column (regardless of whether the consumer
            // sits in `layer`, an enclosing SELECT projection, or an outer lateral join's ON clause).
            if (hiddenInnerTagCols.size() > 0) {
                hiddenInnerTagCols.clear();
            }
            forwardExportedInnerTagColumns(
                    relation.getNestedModel(),
                    joinModel,
                    wrapper,
                    alias.token,
                    copyAlias,
                    false,
                    0
            );
            // `relation` moves inside `wrapper.from` as JOIN_CROSS where outer-depth tables are
            // out of scope: register every reachable inner outer-ref join as a tag source so
            // Pass 3 never lifts non-equality or residual predicates onto `relation.joinCriteria`.
            registerInnerOuterRefJoinsAsTagSources(relation.getNestedModel());
        }

        relation.setJoinType(IQueryModel.JOIN_CROSS);
        relation.setJoinCriteria(null);
        from.getJoinModels().add(relation);
        registerDataSourceAlias(from, relation, 1);
        layer.getJoinModels().setQuick(index, joinModel);
        layer.addModelAliasIndex(alias, index);
        outerRefCopyWrappers.add(joinModel);
        collectCopyTag(alias.token, copyAlias, outerToInnerAlias, tag);
        return joinModel;
    }

    private boolean addForwardedInnerTagColumn(
            CharSequence colSlice,
            IQueryModel joinModel,
            IQueryModel wrapper,
            CharSequence aliasToken,
            CharSequence copyAlias,
            int position
    ) {
        if (colSlice != null
                && (Chars.startsWith(colSlice, OUTER_REF_PREFIX) || Chars.startsWith(colSlice, FULL_JOIN_TAG_PREFIX))
                && !Chars.startsWith(colSlice, copyAlias)
                && !joinModel.isFullJoinCoalescedTag(colSlice)
                && hiddenInnerTagCols.excludes(colSlice)
                && wrapper.getAliasToColumnMap().excludes(colSlice)) {
            characterStore.newEntry();
            characterStore.put(colSlice);
            final CharSequence colName = characterStore.toImmutable();
            final QueryColumn passCol = queryColumnPool.next().of(
                    colName,
                    expressionNodePool.next().of(
                            ExpressionNode.LITERAL,
                            qualifyWithAlias(aliasToken, colName),
                            0,
                            position
                    ),
                    false
            );
            passCol.setGenerated(true);
            wrapper.addBottomUpColumnIfNotExists(passCol);
            return true;
        }
        return false;
    }

    private void forwardExportedInnerTagColumns(
            IQueryModel m,
            IQueryModel joinModel,
            IQueryModel wrapper,
            CharSequence aliasToken,
            CharSequence copyAlias,
            boolean crossedWildcard,
            int depth
    ) {
        if (m == null || depth > 16) {
            return;
        }
        if (m instanceof QueryModelWrapper qmw) {
            m = qmw.getDelegate();
        }
        if (crossedWildcard && m.isOuterRefWildcardExcluded()) {
            return;
        }
        final ObjList<QueryColumn> cols = m.getBottomUpColumns();
        if (cols.size() > 0) {
            boolean hasBareStar = false;
            boolean hasQualifiedStar = false;
            final IQueryModel below = m.getNestedModel();
            for (int i = 0, n = cols.size(); i < n; i++) {
                final QueryColumn qc = cols.getQuick(i);
                final ExpressionNode ast = qc.getAst();
                if (ast != null && ast.isWildcard()) {
                    if (Chars.indexOfLastUnquoted(ast.token, '.') < 0) {
                        hasBareStar = true;
                    } else {
                        hasQualifiedStar = true;
                    }
                    continue;
                }
                if (!crossedWildcard || qc.isIncludeIntoWildcard()) {
                    addForwardedInnerTagColumn(
                            qc.getAlias(),
                            joinModel,
                            wrapper,
                            aliasToken,
                            copyAlias,
                            ast != null ? ast.position : m.getModelPosition()
                    );
                } else if (qc.getAlias() != null) {
                    // This column is hidden from wildcards above `m`; do not forward the same
                    // tag name from a deeper outer-ref join either.
                    hiddenInnerTagCols.add(qc.getAlias());
                }
            }
            if (below != null) {
                if (hasBareStar) {
                    forwardExportedInnerTagColumns(below, joinModel, wrapper, aliasToken, copyAlias, true, depth + 1);
                } else if (hasQualifiedStar) {
                    for (int i = 0, n = cols.size(); i < n; i++) {
                        final ExpressionNode ast = cols.getQuick(i).getAst();
                        if (ast != null && ast.isWildcard()) {
                            final int wDot = Chars.indexOfLastUnquoted(ast.token, '.');
                            if (wDot > 0) {
                                final int relIdx = below.getModelAliasIndex(ast.token, 0, wDot);
                                if (relIdx >= 0) {
                                    final IQueryModel rel = below.getJoinModels().getQuick(relIdx);
                                    if (rel.getNestedModel() != null) {
                                        forwardExportedInnerTagColumns(rel.getNestedModel(), joinModel, wrapper, aliasToken, copyAlias, true, depth + 1);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            return;
        }
        // Flat FROM layer: inspect joinModels (outer-ref joins and, under a wildcard, nested subqueries).
        final ObjList<IQueryModel> jms = m.getJoinModels();
        for (int j = 0, jn = jms.size(); j < jn; j++) {
            final IQueryModel jm = jms.getQuick(j);
            if (!crossedWildcard) {
                for (int t = 0, tn = jm.getFullJoinCoalescedTagCount(); t < tn; t++) {
                    addForwardedInnerTagColumn(
                            jm.getFullJoinTagName(t),
                            joinModel,
                            wrapper,
                            aliasToken,
                            copyAlias,
                            jm.getModelPosition()
                    );
                }
            }
            if (j > 0 && jm.getAlias() != null && Chars.startsWith(jm.getAlias().token, OUTER_REF_PREFIX)) {
                final IQueryModel outerNested = jm.getNestedModel();
                if (outerNested != null && (!crossedWildcard || !outerNested.isOuterRefWildcardExcluded())) {
                    final ObjList<QueryColumn> outerCols = outerNested.getBottomUpColumns();
                    for (int k = 0, kn = outerCols.size(); k < kn; k++) {
                        final QueryColumn qc = outerCols.getQuick(k);
                        if (!crossedWildcard || qc.isIncludeIntoWildcard()) {
                            addForwardedInnerTagColumn(
                                    qc.getAlias(),
                                    joinModel,
                                    wrapper,
                                    aliasToken,
                                    copyAlias,
                                    jm.getModelPosition()
                            );
                        }
                    }
                }
            } else if (j > 0 && crossedWildcard && jm.getNestedModel() != null) {
                forwardExportedInnerTagColumns(jm.getNestedModel(), joinModel, wrapper, aliasToken, copyAlias, true, depth + 1);
            }
        }
        if (m.getNestedModel() != null) {
            forwardExportedInnerTagColumns(m.getNestedModel(), joinModel, wrapper, aliasToken, copyAlias, crossedWildcard, depth + 1);
        }
    }

    private void registerInnerOuterRefJoinsAsTagSources(IQueryModel model) {
        IQueryModel m = model;
        while (m != null && !(m instanceof QueryModelWrapper)) {
            for (int j = 1, n = m.getJoinModels().size(); j < n; j++) {
                final IQueryModel jm = m.getJoinModels().getQuick(j);
                if (jm.getAlias() != null
                        && Chars.startsWith(jm.getAlias().token, OUTER_REF_PREFIX)
                        && !isTagSourceOuterRefJoin(jm)) {
                    tagSourceOuterRefJoins.add(jm);
                }
            }
            m = m.getNestedModel();
        }
    }

    // Checks whether Pass 3 may safely eliminate a clonedOuterRef that feeds a FULL JOIN coalesced
    // tag. Elimination is permitted only when every substituted inner column has the exact same
    // known non-SYMBOL type as the outer column, so master and slave tags always share an identical
    // physical type (and for SYMBOL, the single SharedPrimary SymbolTable).
    private boolean canEliminateFullJoinTagSource(
            IQueryModel outerRefJm,
            IQueryModel dataSourceLayer,
            ObjList<QueryColumn> outerRefCols
    ) {
        IQueryModel origSubquery = outerRefJm.getNestedModel();
        if (origSubquery instanceof QueryModelWrapper wrapper) {
            origSubquery = wrapper.getDelegate();
        }
        while (origSubquery != null && outerRefRenamingLayers.contains(origSubquery)) {
            final IQueryModel inner = origSubquery.getNestedModel();
            final IQueryModel renamed = inner != null ? inner.getNestedModel() : null;
            origSubquery = renamed instanceof QueryModelWrapper wrapper ? wrapper.getDelegate() : renamed;
        }
        if (origSubquery == null || origSubquery.getNestedModel() == null) {
            return false;
        }
        final ObjList<QueryColumn> origCols = origSubquery.getBottomUpColumns();
        if (origCols.size() != outerRefCols.size()) {
            return false;
        }
        final IQueryModel outerSourceLayer = origSubquery.getNestedModel();
        for (int j = 0, n = outerRefCols.size(); j < n; j++) {
            final CharSequence colAlias = outerRefCols.getQuick(j).getAlias();
            final CharSequence innerEquiv = outerToInnerAlias.get(colAlias);
            if (innerEquiv == null) {
                return false;
            }
            final ExpressionNode outerAst = origCols.getQuick(j).getAst();
            if (outerAst == null || outerAst.type != ExpressionNode.LITERAL) {
                return false;
            }
            final int outerType = resolveColumnTypeInLayer(outerSourceLayer, outerAst.token, 0, null);
            if (outerType < 0
                    || ColumnType.isSymbol(outerType)
                    || outerType == ColumnType.NULL
                    || outerType == ColumnType.VARCHAR_SLICE) {
                return false;
            }
            final int innerType = resolveColumnTypeInLayer(dataSourceLayer, innerEquiv, 0, outerRefJm);
            if (innerType != outerType) {
                return false;
            }
        }
        return true;
    }

    private boolean exprReferencesOuterRefColumn(ExpressionNode node, CharSequence outerRefAlias, CharSequence colAlias) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return matchesOuterRefColumn(node.token, outerRefAlias, colAlias);
        }
        if (node.type == ExpressionNode.QUERY && node.queryModel != null) {
            return modelReferencesOuterRefColumn(node.queryModel, outerRefAlias, colAlias);
        }
        if (exprReferencesOuterRefColumn(node.lhs, outerRefAlias, colAlias)
                || exprReferencesOuterRefColumn(node.rhs, outerRefAlias, colAlias)) {
            return true;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (exprReferencesOuterRefColumn(node.args.getQuick(i), outerRefAlias, colAlias)) {
                return true;
            }
        }
        if (node.windowExpression != null) {
            final ObjList<ExpressionNode> partitionBy = node.windowExpression.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                if (exprReferencesOuterRefColumn(partitionBy.getQuick(i), outerRefAlias, colAlias)) {
                    return true;
                }
            }
            final ObjList<ExpressionNode> winOrderBy = node.windowExpression.getOrderBy();
            for (int i = 0, n = winOrderBy.size(); i < n; i++) {
                if (exprReferencesOuterRefColumn(winOrderBy.getQuick(i), outerRefAlias, colAlias)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean matchesOuterRefColumn(CharSequence token, CharSequence outerRefAlias, CharSequence colAlias) {
        if (Chars.equalsIgnoreCase(token, colAlias)) {
            return true;
        }
        final int dot = Chars.indexOf(token, '.');
        return dot > 0
                && matchesOuterRefAlias(token, outerRefAlias)
                && Chars.equalsIgnoreCase(colAlias, token, dot + 1, token.length());
    }

    private boolean modelReferencesOuterRefColumn(IQueryModel model, CharSequence outerRefAlias, CharSequence colAlias) {
        final ObjList<QueryColumn> cols = model.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            final QueryColumn col = cols.getQuick(i);
            if (exprReferencesOuterRefColumn(col.getAst(), outerRefAlias, colAlias)) {
                return true;
            }
            if (col instanceof WindowExpression we) {
                final ObjList<ExpressionNode> partitionBy = we.getPartitionBy();
                for (int wi = 0, wn = partitionBy.size(); wi < wn; wi++) {
                    if (exprReferencesOuterRefColumn(partitionBy.getQuick(wi), outerRefAlias, colAlias)) {
                        return true;
                    }
                }
                final ObjList<ExpressionNode> winOrderBy = we.getOrderBy();
                for (int wi = 0, wn = winOrderBy.size(); wi < wn; wi++) {
                    if (exprReferencesOuterRefColumn(winOrderBy.getQuick(wi), outerRefAlias, colAlias)) {
                        return true;
                    }
                }
            }
        }
        if (exprReferencesOuterRefColumn(model.getWhereClause(), outerRefAlias, colAlias)
                || exprReferencesOuterRefColumn(model.getSampleBy(), outerRefAlias, colAlias)) {
            return true;
        }
        final ObjList<ExpressionNode> groupBy = model.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            if (exprReferencesOuterRefColumn(groupBy.getQuick(i), outerRefAlias, colAlias)) {
                return true;
            }
        }
        final ObjList<ExpressionNode> orderBy = model.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            if (exprReferencesOuterRefColumn(orderBy.getQuick(i), outerRefAlias, colAlias)) {
                return true;
            }
        }
        final ObjList<ExpressionNode> latestBy = model.getLatestBy();
        for (int i = 0, n = latestBy.size(); i < n; i++) {
            if (exprReferencesOuterRefColumn(latestBy.getQuick(i), outerRefAlias, colAlias)) {
                return true;
            }
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            if (exprReferencesOuterRefColumn(joinModels.getQuick(i).getJoinCriteria(), outerRefAlias, colAlias)) {
                return true;
            }
        }
        return false;
    }

    // Resolves a column literal's physical ColumnType in `layer`, walking through simple
    // pass-through non-union CTE/subquery projections and FULL JOIN coalesced tags. Returns -1
    // whenever the column is computed, aggregated, comes from a set operation/table function, or
    // otherwise cannot be proved to keep a single physical table column type.
    private int resolveColumnTypeInLayer(
            IQueryModel layer,
            CharSequence token,
            int depth,
            IQueryModel skipSibling
    ) {
        if (layer == null || token == null || depth > 16) {
            return -1;
        }
        if (layer instanceof QueryModelWrapper wrapper) {
            layer = wrapper.getDelegate();
        }
        if (layer.getUnionModel() != null) {
            return -1;
        }
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        final IQueryModel table;
        final CharSequence colName;
        if (dot > 0) {
            final int idx = layer.getModelAliasIndex(token, 0, dot);
            if (idx < 0) {
                return -1;
            }
            table = layer.getJoinModels().getQuick(idx);
            colName = token.subSequence(dot + 1, token.length());
        } else {
            IQueryModel matched = null;
            boolean hasUnknownSibling = false;
            final ObjList<IQueryModel> jms = layer.getJoinModels();
            for (int i = 0, n = jms.size(); i < n; i++) {
                final IQueryModel candidate = jms.getQuick(i);
                if (candidate == skipSibling) {
                    continue;
                }
                if (candidate.getAliasToColumnMap().contains(token) || canResolveColumn(token, candidate)) {
                    if (matched != null) {
                        return -1;
                    }
                    matched = candidate;
                } else if (candidate.getTableNameExpr() == null) {
                    // A subquery/UNNEST sibling may auto-rename colliding columns into `token`
                    // during rewriteSelectClause(), making unqualified lookup ambiguous.
                    hasUnknownSibling = true;
                }
            }
            if (matched == null || hasUnknownSibling) {
                return -1;
            }
            table = matched;
            colName = token;
        }
        final int tagIdx = table.getFullJoinCoalescedTagIndex(colName);
        if (tagIdx >= 0) {
            return resolveColumnTypeInLayer(layer, table.getFullJoinTagMasterExpr(tagIdx).token, depth + 1, null);
        }
        if (table.getTableNameExpr() != null) {
            final QueryColumn col = table.getAliasToColumnMap().get(colName);
            return col != null ? col.getColumnType() : -1;
        }
        IQueryModel m = table.getNestedModel();
        int step = depth + 1;
        while (m != null && step <= 16) {
            if (m instanceof QueryModelWrapper wrapper) {
                m = wrapper.getDelegate();
            }
            if (m.getUnionModel() != null) {
                return -1;
            }
            final ObjList<QueryColumn> cols = m.getBottomUpColumns();
            if (cols.size() > 0) {
                if (cols.size() == 1 && hasBareWildcard(cols)) {
                    final IQueryModel below = m.getNestedModel();
                    if (below == null || below.getJoinModels().size() > 1) {
                        // Bare `SELECT *` over a JOIN can auto-rename colliding columns
                        // (e.g. second `k` -> `k1`, displacing `k1` -> `k11`). Fail closed.
                        return -1;
                    }
                    m = below;
                    step++;
                    continue;
                }
                final IQueryModel below = m.getNestedModel();
                for (int i = 0, n = cols.size(); i < n; i++) {
                    final QueryColumn qc = cols.getQuick(i);
                    final ExpressionNode ast = qc.getAst();
                    if (ast != null && ast.isWildcard()) {
                        // A wildcard at i > 0 can collide with an earlier column/wildcard and
                        // trigger createColumnAlias() auto-renaming (`k` -> `k1`).
                        if (i > 0) {
                            return -1;
                        }
                        final int wDot = Chars.indexOfLastUnquoted(ast.token, '.');
                        if (wDot < 0) {
                            // Bare `*` alongside explicit columns can shadow or deduplicate names.
                            return -1;
                        }
                        if (below == null) {
                            return -1;
                        }
                        final int relIdx = below.getModelAliasIndex(ast.token, 0, wDot);
                        if (relIdx < 0) {
                            return -1;
                        }
                        final IQueryModel rel = below.getJoinModels().getQuick(relIdx);
                        final QueryColumn relCol = rel.getAliasToColumnMap().get(colName);
                        if (relCol != null) {
                            if (!relCol.isIncludeIntoWildcard()
                                    || (relCol.isGenerated() && rel.getNestedModel() != null && rel.getNestedModel().isOuterRefWildcardExcluded())) {
                                return -1;
                            }
                            final CharSequence qualified = qualifyWithAlias(ast.token.subSequence(0, wDot), colName);
                            return resolveColumnTypeInLayer(below, qualified, step + 1, null);
                        }
                        if (canResolveColumn(colName, rel)) {
                            final IQueryModel relNested = rel.getNestedModel();
                            if (relNested != null) {
                                final QueryColumn nestedCol = relNested.getAliasToColumnMap().get(colName);
                                if ((nestedCol != null && !nestedCol.isIncludeIntoWildcard())
                                        || relNested.isOuterRefWildcardExcluded()) {
                                    return -1;
                                }
                            }
                            final CharSequence qualified = qualifyWithAlias(ast.token.subSequence(0, wDot), colName);
                            return resolveColumnTypeInLayer(below, qualified, step + 1, null);
                        }
                        // An earlier wildcard can collide with subsequent columns and auto-rename
                        // them (e.g. `SELECT t1.*, t2.k, t2.k1` turns `t2.k` into `k1` and `t2.k1`
                        // into `k11`). Never fall through past a wildcard.
                        return -1;
                    }
                    if (Chars.equalsIgnoreCase(qc.getAlias(), colName)) {
                        if (qc instanceof WindowExpression
                                || ast == null
                                || ast.type != ExpressionNode.LITERAL
                                || hasAliasQuoteOrDot(qc.getAlias())) {
                            return -1;
                        }
                        if (hasEarlierAliasCollisionOrShadow(cols, i, ast.token)) {
                            return -1;
                        }
                        return resolveColumnTypeInLayer(below, ast.token, step + 1, null);
                    }
                }
                return -1;
            }
            if (m.getTableNameExpr() != null || m.getJoinModels().size() > 1) {
                return resolveColumnTypeInLayer(m, colName, step + 1, null);
            }
            m = m.getNestedModel();
            step++;
        }
        return -1;
    }

    // Returns true if any column in cols[0..idx-1] could rename earlier columns into cols[idx]'s
    // name via createColumnAlias() / translatingModel emitLiterals() suffixing (any wildcard,
    // non-LITERAL expression, quoted/dot-stripped alias, or duplicate alias before idx) or shadow
    // an unqualified column reference in astToken.
    private boolean hasEarlierAliasCollisionOrShadow(ObjList<QueryColumn> cols, int idx, CharSequence astToken) {
        if (idx == 0) {
            return false;
        }
        final boolean isUnqualified = Chars.indexOfLastUnquoted(astToken, '.') < 0;
        typeResolveSeenAliases.clear();
        for (int k = 0; k < idx; k++) {
            final QueryColumn prev = cols.getQuick(k);
            final ExpressionNode prevAst = prev.getAst();
            if (prev instanceof WindowExpression
                    || prevAst == null
                    || prevAst.type != ExpressionNode.LITERAL
                    || prevAst.isWildcard()) {
                return true;
            }
            final CharSequence prevAlias = prev.getAlias();
            if (prevAlias == null || hasAliasQuoteOrDot(prevAlias)) {
                return true;
            }
            if (isUnqualified && Chars.equalsIgnoreCase(prevAlias, astToken)) {
                return true;
            }
            if (!typeResolveSeenAliases.add(prevAlias)) {
                return true;
            }
        }
        return false;
    }

    private void rewriteUpperLayerOuterRefs(
            IQueryModel current,
            CharSequence outerRefAlias,
            ObjList<QueryColumn> outerRefCols,
            IQueryModel dataSourceLayer,
            int outerRefJmIndex
    ) {
        upperLayerLiftMap.clear();
        boolean hasAnyRef = false;
        for (int j = 0, n = outerRefCols.size(); j < n; j++) {
            final CharSequence colAlias = outerRefCols.getQuick(j).getAlias();
            final CharSequence innerEquiv = outerToInnerAlias.get(colAlias);
            if (innerEquiv == null || !modelReferencesOuterRefColumn(current, outerRefAlias, colAlias)) {
                continue;
            }
            if (isProjectedBelow(colAlias, current.getNestedModel(), dataSourceLayer, outerRefJmIndex)) {
                upperLayerLiftMap.put(colAlias, colAlias);
            } else {
                final int bindingId = newLiftBinding(innerEquiv, dataSourceLayer);
                exposeLiftedColumn(current.getNestedModel(), innerEquiv, dataSourceLayer, bindingId, 0);
                upperLayerLiftMap.put(colAlias, liftBindingToken(bindingId));
            }
            hasAnyRef = true;
        }
        rewriteOuterRefColumns(current, outerRefAlias, upperLayerLiftMap);
        if (hasAnyRef) {
            rewriteOuterRefsInModelClauses(current, upperLayerLiftMap);
        }
    }

    // SqlOptimiser.rewriteSelectClause0() calls it before it translates the projection of the model. The
    // binding placeholders of the projection and model clauses, see liftBindingToken(), take the names
    // under which its FROM clause passes the lifted columns on, which rewriteSelectClause() gave them
    // when it translated the layers below.
    void bindLiftedColumns(IQueryModel model) throws SqlException {
        if (liftBindingSources.size() == 0) {
            return;
        }
        final IQueryModel base = model.getNestedModel();
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            bindLiftedRefs(column.getAst(), base, null);
            if (column instanceof WindowExpression we) {
                final ObjList<ExpressionNode> partitionBy = we.getPartitionBy();
                for (int wi = 0, wn = partitionBy.size(); wi < wn; wi++) {
                    bindLiftedRefs(partitionBy.getQuick(wi), base, null);
                }
                final ObjList<ExpressionNode> winOrderBy = we.getOrderBy();
                for (int wi = 0, wn = winOrderBy.size(); wi < wn; wi++) {
                    bindLiftedRefs(winOrderBy.getQuick(wi), base, null);
                }
            }
        }
        bindLiftedModelClauses(model);
    }

    private boolean isLiftBindingJoinModel(IQueryModel joinModel) {
        for (int i = 0, n = liftBindingJoinModels.size(); i < n; i++) {
            if (liftBindingJoinModels.getQuick(i) == joinModel) {
                return true;
            }
        }
        return false;
    }

    // Binds lift-binding placeholders in WHERE, GROUP BY, ORDER BY, SAMPLE BY, and LATEST BY
    // of a model (including flat models that rewriteSelectClause0() does not visit). Join criteria
    // of sibling join models are bound separately after all join models of the level are rewritten
    // (bindLiftedLevelJoinCriteria / bindLiftedJoinCriteria).
    void bindLiftedModelClauses(IQueryModel model) throws SqlException {
        if (liftBindingSources.size() == 0 || model == null || !model.isOptimisable()) {
            return;
        }
        final IQueryModel base = model.getBottomUpColumns().size() > 0 ? model.getNestedModel() : model;
        if (base == null) {
            return;
        }
        bindLiftedRefs(model.getWhereClause(), base, null);
        bindLiftedRefs(model.getSampleBy(), base, null);
        final ObjList<ExpressionNode> groupBy = model.getGroupBy();
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            bindLiftedRefs(groupBy.getQuick(i), base, null);
        }
        final ObjList<ExpressionNode> orderBy = model.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            bindLiftedRefs(orderBy.getQuick(i), base, null);
        }
        final ObjList<ExpressionNode> latestBy = model.getLatestBy();
        for (int i = 0, n = latestBy.size(); i < n; i++) {
            bindLiftedRefs(latestBy.getQuick(i), base, null);
        }
    }

    // Binds lift-binding placeholders in join criteria of all join models at this level after
    // their rewriteSelectClause() passes complete. For a lateral join in liftBindingJoinModels,
    // bindLiftedRefs leaves placeholders qualified with that join's own alias for
    // bindLiftedJoinCriteria(), while still binding unqualified placeholders lifted from sibling
    // relations in this level.
    void bindLiftedLevelJoinCriteria(IQueryModel model) throws SqlException {
        if (liftBindingSources.size() == 0 || model == null || !model.isOptimisable()) {
            return;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            bindLiftedRefs(jm.getJoinCriteria(), model, null, isLiftBindingJoinModel(jm) ? jm : null);
        }
    }

    // SqlOptimiser.optimise() calls it once rewriteSelectClause() has translated every layer. The binding
    // placeholders in the criteria of the lateral joins take the names under which their sub-queries pass
    // the lifted columns on.
    void bindLiftedJoinCriteria() throws SqlException {
        for (int i = 0, n = liftBindingJoinModels.size(); i < n; i++) {
            final IQueryModel joinModel = liftBindingJoinModels.getQuick(i);
            bindLiftedRefs(joinModel.getJoinCriteria(), null, joinModel);
        }
        liftBindingJoinModels.clear();
    }

    // Returns whether every name that a filter of the model reads, in the LATERAL body that outerModel joins at
    // lateralJoinIndex, names a column of a table: one that the model reads, or one of the outer query, which the
    // rewrite reads the name from as a correlated reference. SqlOptimiser folds the x IN ALL predicates of such a
    // filter ahead of the rewrite, when only these names resolve, so that a predicate which holds for every row
    // correlates the body with nothing. It folds any other filter after rewriteSelectClause(), which checks every
    // name, see SqlOptimiser.foldLateralInAllPredicates().
    boolean isInAllFilterResolved(IQueryModel model, ExpressionNode filter, IQueryModel outerModel, int lateralJoinIndex) {
        if (filter == null) {
            return true;
        }
        if (filter.type == ExpressionNode.LITERAL) {
            return isInAllLiteralResolved(filter.token, model, outerModel, lateralJoinIndex);
        }
        // a sub-query reads names of its own, which its compile checks
        if (filter.type == ExpressionNode.QUERY) {
            return false;
        }
        assert filter.windowExpression == null : "SqlOptimiser.validateNoWindowFunctionsInWhereClauses() refuses a window function in a filter";
        if (!isInAllFilterResolved(model, filter.lhs, outerModel, lateralJoinIndex)
                || !isInAllFilterResolved(model, filter.rhs, outerModel, lateralJoinIndex)) {
            return false;
        }
        for (int i = 0, n = filter.args.size(); i < n; i++) {
            if (!isInAllFilterResolved(model, filter.args.getQuick(i), outerModel, lateralJoinIndex)) {
                return false;
            }
        }
        return true;
    }

    // All columns visible inside a LATERAL layer (both its own join models and active enclosing
    // lateral scopes), used by SqlOptimiser.isNullRejectingPredicate() to resolve opposite-side columns.
    private class LayerAllColumnTypes implements SqlOptimiser.NullRowColumnTypes {
        private IQueryModel layer;

        void clear() {
            layer = null;
        }

        @Override
        public int getColumnType(ExpressionNode literal) {
            return literal.lateralDepth != 0
                    ? getOuterColumnType(literal)
                    : getTableColumnType(layer, literal, 0, layer.getJoinModels().size() - 1);
        }

        SqlOptimiser.NullRowColumnTypes of(IQueryModel layer) {
            this.layer = layer;
            return this;
        }
    }

    // The columns of the NULL row of the tables of the layer from lo to hi, which a join NULL-extends
    // together, see isNullRejectingConjunct() and getTableColumnType()
    private static class LayerNullRowColumnTypes implements SqlOptimiser.NullRowColumnTypes {
        private int hi;
        private IQueryModel layer;
        private int lo;

        void clear() {
            layer = null;
        }

        @Override
        public int getColumnType(ExpressionNode literal) {
            return getTableColumnType(layer, literal, lo, hi);
        }

        SqlOptimiser.NullRowColumnTypes of(IQueryModel layer, int lo, int hi) {
            this.layer = layer;
            this.lo = lo;
            this.hi = hi;
            return this;
        }
    }

    // Single-branch active tag accumulated by terminateWithTaggedPrefix(). Every FULL join collapses
    // its two branch tag tuples into coalesced tag columns on the JOIN_FULL_OUTER model itself, so
    // the active prefix tag always stays a single tuple of plain column literals.
    private static final class TaggedPrefix {
        final ObjList<ExpressionNode> cols = new ObjList<>();

        void clear() {
            cols.clear();
        }

        boolean isEmpty() {
            return cols.size() == 0;
        }

        void set(ObjList<ExpressionNode> source) {
            cols.clear();
            cols.addAll(source);
        }

        ObjList<ExpressionNode> singleBranchCols() {
            assert cols.size() > 0;
            return cols;
        }
    }
}
