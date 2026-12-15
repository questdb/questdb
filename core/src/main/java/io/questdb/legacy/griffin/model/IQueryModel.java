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

package io.questdb.legacy.griffin.model;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;

public interface IQueryModel extends Mutable, ExecutionModel, AliasTranslator, Sinkable {

    int JOIN_ASOF = 4;
    int JOIN_CROSS = 3;
    int JOIN_CROSS_FULL = 12;
    int JOIN_CROSS_LEFT = 8;
    int JOIN_CROSS_RIGHT = 11;
    int JOIN_FULL_OUTER = 10;
    int JOIN_HORIZON = 13;
    int JOIN_INNER = 1;
    int JOIN_LATERAL_CROSS = 16;
    int JOIN_LATERAL_INNER = 14;
    int JOIN_LATERAL_LEFT = 15;
    int JOIN_LEFT_OUTER = 2;
    int JOIN_LT = 6;
    int JOIN_NONE = 0;
    int JOIN_RIGHT_OUTER = 9;
    int JOIN_SPLICE = 5;
    int JOIN_UNNEST = 17;
    int JOIN_MAX = JOIN_UNNEST;
    int JOIN_WINDOW = 7;
    int LATEST_BY_DEPRECATED = 1;
    int LATEST_BY_NEW = 2;
    int LATEST_BY_NONE = 0;
    String NO_ROWID_MARKER = "*!*";
    int ORDER_DIRECTION_ASCENDING = 0;
    int ORDER_DIRECTION_DESCENDING = 1;
    int SELECT_MODEL_CHOOSE = 1;
    int SELECT_MODEL_CURSOR = 6;
    int SELECT_MODEL_DISTINCT = 5;
    int SELECT_MODEL_GROUP_BY = 4;
    int SELECT_MODEL_HORIZON_JOIN = 9;
    int SELECT_MODEL_NONE = 0;
    int SELECT_MODEL_SHOW = 7;
    int SELECT_MODEL_VIRTUAL = 2;
    int SELECT_MODEL_WINDOW = 3;
    int SELECT_MODEL_WINDOW_JOIN = 8;
    int SET_OPERATION_EXCEPT = 2;
    int SET_OPERATION_EXCEPT_ALL = 3;
    int SET_OPERATION_INTERSECT = 4;
    int SET_OPERATION_INTERSECT_ALL = 5;
    int SET_OPERATION_UNION = 1;
    // types of set operations between this and union model
    int SET_OPERATION_UNION_ALL = 0;
    int SHOW_COLUMNS = 2;
    int SHOW_CREATE_DATABASE = 18;
    int SHOW_CREATE_LIVE_VIEW = 19;
    int SHOW_CREATE_MAT_VIEW = 15;
    int SHOW_CREATE_TABLE = 14;
    int SHOW_CREATE_VIEW = 17;
    int SHOW_DATE_STYLE = 9;
    int SHOW_DEFAULT_TRANSACTION_READ_ONLY = 16;
    int SHOW_MAX_IDENTIFIER_LENGTH = 6;
    int SHOW_PARAMETERS = 11;
    int SHOW_PARTITIONS = 3;
    int SHOW_SEARCH_PATH = 8;
    int SHOW_SERVER_VERSION = 12;
    int SHOW_SERVER_VERSION_NUM = 13;
    int SHOW_STANDARD_CONFORMING_STRINGS = 7;
    int SHOW_TABLES = 1;
    int SHOW_TIME_ZONE = 10;
    int SHOW_TRANSACTION = 4;
    int SHOW_TRANSACTION_ISOLATION_LEVEL = 5;
    String SUB_QUERY_ALIAS_PREFIX = "_xQdbA";

    /**
     * Recursively clones the current value of whereClause for the model and its sub-models into the
     * backupWhereClause field, preserving any backup already recorded on a model.
     */
    static void backupWhereClause(final ObjectPool<ExpressionNode> pool, final IQueryModel model) {
        IQueryModel current = model;
        while (current != null && current.isOptimisable()) {
            if (current.getUnionModel() != null) {
                backupWhereClause(pool, current.getUnionModel());
            }
            if (current.getUpdateTableModel() != null) {
                backupWhereClause(pool, current.getUpdateTableModel());
            }
            for (int i = 1, n = current.getJoinModels().size(); i < n; i++) {
                final IQueryModel m = current.getJoinModels().get(i);
                if (m != null && current != m) {
                    backupWhereClause(pool, m);
                }
            }
            final ExpressionNode where = current.getWhereClause();
            if (where != null && current.getBackupWhereClause() == null) {
                current.setBackupWhereClause(ExpressionNode.deepClone(pool, where));
                walkWhereSubQueries(pool, where, false, 0);
            }
            current = current.getNestedModel();
        }
    }

    // Horizon join must be the only join in the query level; no other join types can be combined with it.
    // This constraint is enforced at the SQL parser stage.
    static boolean isHorizonJoin(IQueryModel model) {
        if (model == null) {
            return false;
        }
        ObjList<IQueryModel> ms = model.getJoinModels();
        return ms.size() > 1 && ms.get(ms.size() - 1).getJoinType() == JOIN_HORIZON;
    }

    static boolean isLateralJoin(int joinType) {
        return joinType == IQueryModel.JOIN_LATERAL_INNER
                || joinType == IQueryModel.JOIN_LATERAL_LEFT
                || joinType == IQueryModel.JOIN_LATERAL_CROSS;
    }

    // Window join must be the last join in the query; no other join types can follow it.
    // This constraint is enforced at the SQL parser stage.
    static boolean isWindowJoin(IQueryModel model) {
        if (model == null) {
            return false;
        }
        ObjList<IQueryModel> ms = model.getJoinModels();
        return ms.size() > 1 && ms.get(ms.size() - 1).getJoinType() == JOIN_WINDOW;
    }

    /**
     * Recursively restores the whereClause field from backupWhereClause for the model and its sub-models.
     */
    static void restoreWhereClause(final ObjectPool<ExpressionNode> pool, final IQueryModel model) {
        IQueryModel current = model;
        while (current != null && current.isOptimisable()) {
            if (current.getUnionModel() != null) {
                restoreWhereClause(pool, current.getUnionModel());
            }
            if (current.getUpdateTableModel() != null) {
                restoreWhereClause(pool, current.getUpdateTableModel());
            }
            for (int i = 1, n = current.getJoinModels().size(); i < n; i++) {
                final IQueryModel m = current.getJoinModels().get(i);
                if (m != null && current != m) {
                    restoreWhereClause(pool, m);
                }
            }
            final ExpressionNode backup = current.getBackupWhereClause();
            current.setWhereClause(ExpressionNode.deepClone(pool, backup));
            if (backup != null) {
                walkWhereSubQueries(pool, backup, true, 0);
            }
            current = current.getNestedModel();
        }
    }

    private static void walkWhereSubQueries(
            final ObjectPool<ExpressionNode> pool,
            final ExpressionNode node,
            final boolean isRestore,
            final int depth
    ) {
        if (depth >= ExpressionNode.ITERATIVE_TRAVERSAL_DEPTH) {
            walkWhereSubQueriesIterative(pool, node, isRestore);
            return;
        }
        if (node.queryModel != null) {
            if (isRestore) {
                restoreWhereClause(pool, node.queryModel);
            } else {
                backupWhereClause(pool, node.queryModel);
            }
        }
        final int nextDepth = depth + 1;
        if (node.lhs != null) {
            walkWhereSubQueries(pool, node.lhs, isRestore, nextDepth);
        }
        if (node.rhs != null) {
            walkWhereSubQueries(pool, node.rhs, isRestore, nextDepth);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            walkWhereSubQueries(pool, node.args.getQuick(i), isRestore, nextDepth);
        }
    }

    private static void walkWhereSubQueriesIterative(
            final ObjectPool<ExpressionNode> pool,
            final ExpressionNode root,
            final boolean isRestore
    ) {
        final ObjList<ExpressionNode> stack = new ObjList<>();
        stack.add(root);
        while (stack.size() > 0) {
            final int top = stack.size() - 1;
            final ExpressionNode n = stack.getQuick(top);
            stack.setPos(top);
            if (n.queryModel != null) {
                if (isRestore) {
                    restoreWhereClause(pool, n.queryModel);
                } else {
                    backupWhereClause(pool, n.queryModel);
                }
            }
            if (n.lhs != null) {
                stack.add(n.lhs);
            }
            if (n.rhs != null) {
                stack.add(n.rhs);
            }
            for (int i = 0, size = n.args.size(); i < size; i++) {
                stack.add(n.args.getQuick(i));
            }
        }
    }

    void addBottomUpColumn(QueryColumn column) throws SqlException;

    void addBottomUpColumn(QueryColumn column, boolean allowDuplicates) throws SqlException;

    void addBottomUpColumn(int position, QueryColumn column, boolean allowDuplicates) throws SqlException;

    void addBottomUpColumn(int position, QueryColumn column, boolean allowDuplicates, CharSequence additionalMessage) throws SqlException;

    void addBottomUpColumnIfNotExists(QueryColumn column);

    void addDependency(int index);

    void addExpressionModel(ExpressionNode node);

    boolean addField(QueryColumn column);

    void addFullJoinCoalescedTag(CharSequence name, ExpressionNode masterExpr, ExpressionNode slaveExpr);

    void addGroupBy(ExpressionNode node);

    void addHint(CharSequence key, CharSequence value);

    void addJoinColumn(ExpressionNode node);

    void addJoinModel(IQueryModel joinModel);

    void addLateralCountTemplate(QueryColumn template);

    void addLatestBy(ExpressionNode latestBy);

    boolean addModelAliasIndex(ExpressionNode node, int index);

    void addOrderBy(ExpressionNode node, int direction);

    void addParsedWhereNode(ExpressionNode node, boolean innerPredicate);

    void addPivotForColumn(PivotForColumn column);

    void addPivotGroupByColumn(QueryColumn column);

    void addSampleByFill(ExpressionNode sampleByFill);

    void addTopDownColumn(QueryColumn column, CharSequence alias);

    void addUpdateTableColumnMetadata(int columnType, String columnName);

    boolean allowsColumnsChange();

    boolean allowsNestedColumnsChange();

    void clearColumnMapStructs();

    void clearFullJoinCoalescedTags();

    void clearOrderBy();

    void clearSampleBy();

    void clearSharedRefs();

    boolean containsJoin();

    void copyBottomToTopColumns();

    void copyColumnsFrom(IQueryModel other, ObjectPool<QueryColumn> queryColumnPool, ObjectPool<ExpressionNode> expressionNodePool);

    void copyDeclsFrom(IQueryModel model, boolean overrideDeclares) throws SqlException;

    void copyDeclsFrom(LowerCaseCharSequenceObjHashMap<ExpressionNode> decls, boolean overrideDeclares) throws SqlException;

    void copyHints(LowerCaseCharSequenceObjHashMap<CharSequence> hints);

    void copyOrderByAdvice(ObjList<ExpressionNode> orderByAdvice);

    void copyOrderByDirectionAdvice(IntList orderByDirection);

    void copySharedRefs(IQueryModel model);

    void copyUpdateTableMetadata(IQueryModel updateTableModel);

    QueryColumn findBottomUpColumnByAst(ExpressionNode node);

    ExpressionNode getAlias();

    LowerCaseCharSequenceIntHashMap getAliasSequenceMap();

    LowerCaseCharSequenceObjHashMap<QueryColumn> getAliasToColumnMap();

    LowerCaseCharSequenceObjHashMap<CharSequence> getAliasToColumnNameMap();

    boolean getAllowPropagationOfOrderByAdvice();

    ExpressionNode getAsOfJoinTolerance();

    ExpressionNode getBackupWhereClause();

    ObjList<QueryColumn> getBottomUpColumns();

    int getColumnAliasIndex(CharSequence alias);

    LowerCaseCharSequenceObjHashMap<CharSequence> getColumnNameToAliasMap();

    ObjList<QueryColumn> getColumns();

    ExpressionNode getConditionalScanFilter();

    int getConditionalScanMaxWhereOrder();

    int getConditionalScanMinWhereOrder();

    ExpressionNode getConstWhereClause();

    ObjList<LowerCaseCharSequenceIntHashMap> getCorrelatedColumns();

    LowerCaseCharSequenceObjHashMap<ExpressionNode> getDecls();

    IntHashSet getDependencies();

    /**
     * The materialized view this model reads through its EXPIRE ROWS policy, as the caller wrote it: the
     * view name at the position of its reference. The parser sets it on the model that held the reference
     * when it rewrites that reference into the keep-filter sub-query, so code generation can name the view
     * when the rewritten read cannot serve an operator that needs a plain table. Null for any other model.
     */
    ExpressionNode getExpiryViewNameExpr();

    ObjList<ExpressionNode> getExpiryWindowPartitionBy();

    ObjList<ExpressionNode> getExpressionModels();

    ExpressionNode getFillBucketKey();

    ExpressionNode getFillFrom();

    ExpressionNode getFillOffset();

    ExpressionNode getFillStride();

    ExpressionNode getFillTimezoneName();

    ExpressionNode getFillTo();

    ObjList<ExpressionNode> getFillValues();

    ObjList<ExpressionNode> getGroupBy();

    int getGroupByPosition();

    ObjList<CharSequence> getGroupingKeyAliases();

    ObjList<IntList> getGroupingSets();

    LowerCaseCharSequenceObjHashMap<CharSequence> getHints();

    HorizonJoinContext getHorizonJoinContext();

    ObjList<ExpressionNode> getJoinColumns();

    JoinContext getJoinContext();

    ExpressionNode getJoinCriteria();

    int getJoinKeywordPosition();

    ObjList<IQueryModel> getJoinModels();

    int getJoinType();

    ObjList<QueryColumn> getLateralCountTemplates();

    ObjList<ExpressionNode> getLatestBy();

    int getLatestByType();

    ExpressionNode getLimitAdviceHi();

    ExpressionNode getLimitAdviceLo();

    ExpressionNode getLimitHi();

    ExpressionNode getLimitLo();

    int getLimitPosition();

    long getMetadataVersion();

    int getModelAliasIndex(CharSequence modelAlias, int start, int end);

    LowerCaseCharSequenceIntHashMap getModelAliasIndexes();

    int getModelPosition();

    CharSequence getName();

    LowerCaseCharSequenceObjHashMap<WindowExpression> getNamedWindows();

    IQueryModel getNestedModel();

    ObjList<ExpressionNode> getOrderBy();

    ObjList<ExpressionNode> getOrderByAdvice();

    int getOrderByAdviceMnemonic();

    IntList getOrderByDirection();

    IntList getOrderByDirectionAdvice();

    int getOrderByPosition();

    LowerCaseCharSequenceIntHashMap getOrderHash();

    IntList getOrderedJoinModels();

    ExpressionNode getOriginatingViewNameExpr();

    ExpressionNode getOuterJoinExpressionClause();

    /**
     * Names of the DECLARE variables this model marked {@code AUDITED}, i.e. whose resolved value
     * a read of an audited view records. Independent of {@link #getOverridableDecls()}: a variable
     * that no caller can set still varies per execution when its default is not constant.
     */
    LowerCaseCharSequenceHashSet getAuditedDecls();

    LowerCaseCharSequenceHashSet getOverridableDecls();

    ObjList<ExpressionNode> getParsedWhere();

    ObjList<PivotForColumn> getPivotForColumns();

    ObjList<QueryColumn> getPivotGroupByColumns();

    ExpressionNode getPostJoinWhereClause();

    int getRefCount(CharSequence alias);

    ObjList<ViewDefinition> getReferencedViews();

    ObjList<ViewAuditModel> getViewAudits();

    // getQueryModel() is inherited from ExecutionModel with return type QueryModel

    ExpressionNode getSampleBy();

    ObjList<ExpressionNode> getSampleByFill();

    ExpressionNode getSampleByFrom();

    ExpressionNode getSampleByOffset();

    ExpressionNode getSampleByTimezoneName();

    ExpressionNode getSampleByTo();

    ExpressionNode getSampleByUnit();

    int getSelectModelType();

    int getSetOperationType();

    int getSharedRefCount();

    ObjList<QueryModelWrapper> getSharedRefs();

    int getShowCreateDatabaseInclude();

    int getShowKind();

    ExpressionNode getSubsample();

    int getSubsamplePosition();

    int getTableId();

    CharSequence getTableName();

    ExpressionNode getTableNameExpr();

    RecordCursorFactory getTableNameFunction();

    ExpressionNode getTimestamp();

    int getTimestampColumnIndex();

    CharSequence getTimestampOffsetAlias();

    char getTimestampOffsetUnit();

    int getTimestampOffsetValue();

    CharSequence getTimestampSourceColumn();

    ObjList<QueryColumn> getTopDownColumns();

    IQueryModel getUnionModel();

    ObjList<CharSequence> getUnnestColumnAliases();

    ObjList<ExpressionNode> getUnnestExpressions();

    ObjList<ObjList<CharSequence>> getUnnestJsonColumnNames();

    ObjList<IntList> getUnnestJsonColumnTypes();

    int getUnnestOutputColumnCount();

    ObjList<ExpressionNode> getUpdateExpressions();

    ObjList<CharSequence> getUpdateTableColumnNames();

    IntList getUpdateTableColumnTypes();

    IQueryModel getUpdateTableModel();

    TableToken getUpdateTableToken();

    ExpressionNode getViewNameExpr();

    ExpressionNode getWhereClause();

    ObjList<CharSequence> getWildcardColumnNames();

    WindowJoinContext getWindowJoinContext();

    LowerCaseCharSequenceObjHashMap<WithClauseModel> getWithClauses();

    boolean hasExplicitTimestamp();

    boolean hasGroupingSets();

    boolean hasSharedRefs();

    boolean hasTimestampOffset();

    void incrementColumnRefCount(CharSequence alias, int refCount);

    boolean isArtificialStar();

    boolean isCacheable();

    boolean isConditionalNullExtensionMatched();

    boolean isCorrelatedAtDepth(int depth);

    boolean isCteModel();

    boolean isDistinct();

    boolean isExplicitTimestamp();

    /**
     * True for the query block the parser builds to hold a row-expiry keep-filter, i.e.
     * {@code SELECT * FROM "t" WHERE NOT (<predicate>)}. {@code SqlOptimiser.optimiseBooleanNot} leaves
     * such a block's WHERE alone; see {@code SqlParser.keepFilterWhereText} for why the NOT has to stay.
     */
    boolean isExpiryKeepFilter();

    /**
     * True on the model that carries {@link #getExpiryViewNameExpr()} when the view's EXPIRE ROWS policy is a
     * KEEP or window-function policy (see {@code RowExpiryUtil.isStructuralPolicy}). Such a policy decides
     * each row against the other rows of the view, so its read has no per-row filter that a join could
     * take off and apply on its own.
     */
    boolean isExpiryStructuralPolicy();

    boolean isExpiryWindowBarrier();

    boolean isForceBackwardScan();

    // True for a LEFT, RIGHT or FULL outer join whose JoinContext holds only implied equalities promoted
    // from a later INNER join or WHERE predicate, see SqlOptimiser.attachImpliedOuterJoinKeys(). The hash
    // outer join cursor matches pairs on those keys and decides NULL extension from the written ON clause
    // alone, emitting a NULL-extended row only when it also satisfies the implied keys.
    boolean isImpliedKeyOuterJoin();

    boolean isLateralCountCoalesceRequired();

    /**
     * Boolean guard deciding, at execution time, whether the lateral scalar-count
     * compensation applies. Non-null only when the lateral body carried a LIMIT whose
     * value is not known at compile time (a bind variable). The guard mirrors the
     * row_number filter generated for that LIMIT evaluated at row 1, so the
     * compensation can never disagree with whether the body kept its aggregate row.
     * Kept as an expression rather than a folded decision because a bind variable is
     * only runtime-constant: its value may differ between executions of a cached plan.
     */
    ExpressionNode getLateralCountCoalesceGuard();

    // True for a master-nulling join (RIGHT/FULL) whose master-side NULL-extended rows are guaranteed
    // rejected by a stable WHERE conjunct anchored at or after this join.
    boolean isMasterNullRejected();

    // True for a LEFT join without join keys that may run after the RIGHT and FULL joins with join keys
    // written after it, see SqlOptimiser.constrainRightAndFullJoinsAfterPrefix(). Run there, it returns a
    // row that such a join NULL-extends once, with NULL in its own columns, see OuterJoinNullCheck.
    boolean isMovableAfterOuterJoins();

    boolean isNestedModelIsSubQuery();

    boolean isOptimisable();

    boolean isOrderDescendingByDesignatedTimestampOnly();

    // True for the join that LateralJoinRewriter inserts for the outer references of a LATERAL sub-query
    // when it keeps that join ahead of a RIGHT/FULL join because an ON clause reads the outer row, and the
    // level joins no correlated sub-query. The rewriter then checks that a filter drops the rows that each
    // RIGHT/FULL join after it NULL-extends, so the order as written is exact, see
    // SqlOptimiser.hasUncheckedLateralOuterRefBeforeRightOrFullJoin().
    boolean isOuterRefJoinChecked();

    boolean isOuterRefWildcardExcluded();

    boolean isOwnCorrelatedAtDepth(int depth, int flag);

    boolean isPivot();

    boolean isPivotGroupByColumnHasNoAlias();

    /**
     * True only for the physical table read that the parser introduces for a scalar EXPIRE ROWS policy.
     * Unlike isExpiryKeepFilter(), this also covers timestamp predicates eligible for interval pruning.
     */
    boolean isScalarExpiryRead();

    boolean isSelectTranslation();

    boolean isSkipped();

    boolean isStandaloneUnnest();

    boolean isTemporalJoin();

    boolean isTopDownNameMissing(CharSequence columnName);

    boolean isUnnestJsonSource(int index);

    boolean isUnnestOrdinality();

    boolean isUpdate();

    /**
     * Whether the parser parsed the model from the text of a view the statement reads, rather than from the
     * statement's own text, see {@link #setWrittenInView}. A sub-query of an expression the text of a view writes
     * reads its tables through the view, as the FROM clause of the view does, see
     * {@code SqlOptimiser.optimiseExpressionModels()}. One the statement writes, or a value the statement declares
     * gives to a variable the view reads in an expression, reads them as the principal that runs the statement. A
     * value the view reads as a table, with {@code FROM @v}, becomes a source of the text of the view, and reads its
     * tables through the view, as it does in the FROM clause of the view.
     */
    boolean isWrittenInView();

    void makeCorrelatedAtDepth(int depth, int flags);

    void mergePartially(IQueryModel baseModel, ObjectPool<QueryColumn> queryColumnPool);

    void moveGroupByFrom(IQueryModel model);

    void moveJoinAliasFrom(IQueryModel that);

    void moveLimitFrom(IQueryModel baseModel);

    void moveOrderByFrom(IQueryModel model);

    void moveSubsampleFrom(IQueryModel baseModel);

    void moveSampleByFrom(IQueryModel model);

    IntList nextOrderedJoinModels();

    ObjList<ExpressionNode> parseWhereClause();

    void recordViews(LowerCaseCharSequenceObjHashMap<ViewDefinition> viewDefinitions);

    void recordViewAudits(ObjList<ViewAuditModel> viewAudits);

    void recordViews(ObjList<ViewDefinition> viewDefinitions);

    void removeColumn(int columnIndex);

    void removeDependency(int index);

    void replaceColumn(int columnIndex, QueryColumn newColumn);

    void replaceColumnNameMap(CharSequence alias, CharSequence oldToken, CharSequence newToken);

    void replaceJoinModel(int pos, IQueryModel model);

    void setAlias(ExpressionNode alias);

    void setAllowPropagationOfOrderByAdvice(boolean value);

    void setArtificialStar(boolean artificialStar);

    void setAsOfJoinTolerance(ExpressionNode asOfJoinTolerance);

    void setBackupWhereClause(ExpressionNode backupWhereClause);

    void setCacheable(boolean b);

    void setConditionalNullExtensionMatched(boolean conditionalNullExtensionMatched);

    void setConditionalScanFilter(ExpressionNode conditionalScanFilter);

    void setConditionalScanWhereOrder(int minWhereOrder, int maxWhereOrder);

    void setConstWhereClause(ExpressionNode constWhereClause);

    void setContext(JoinContext context);

    void setDistinct(boolean distinct);

    void setExplicitTimestamp(boolean explicitTimestamp);

    void setExpiryKeepFilter(boolean isExpiryKeepFilter);

    void setExpiryStructuralPolicy(boolean isExpiryStructuralPolicy);

    void setExpiryViewNameExpr(ExpressionNode expiryViewNameExpr);

    void setExpiryWindowBarrier(boolean isExpiryWindowBarrier);

    void setFillBucketKey(ExpressionNode fillBucketKey);

    void setFillFrom(ExpressionNode fillFrom);

    void setFillOffset(ExpressionNode fillOffset);

    void setFillStride(ExpressionNode fillStride);

    void setFillTimezoneName(ExpressionNode fillTimezoneName);

    void setFillTo(ExpressionNode fillTo);

    void setFillValues(ObjList<ExpressionNode> fillValues);

    void setForceBackwardScan(boolean forceBackwardScan);

    void setGroupByPosition(int groupByPosition);

    void setImpliedKeyOuterJoin(boolean impliedKeyOuterJoin);

    void setIsCteModel(boolean isCteModel);

    void setIsUpdate(boolean isUpdate);

    void setJoinCriteria(ExpressionNode joinCriteria);

    void setJoinKeywordPosition(int position);

    void setJoinType(int joinType);

    void setLateralCountCoalesceGuard(ExpressionNode guard);

    void setLateralCountCoalesceRequired(boolean isLateralCountCoalesceRequired);

    void setLatestByType(int latestByType);

    void setLimit(ExpressionNode lo, ExpressionNode hi);

    void setLimitAdvice(ExpressionNode lo, ExpressionNode hi);

    void setLimitPosition(int limitPosition);

    void setMasterNullRejected(boolean masterNullRejected);

    void setMetadataVersion(long metadataVersion);

    void setModelPosition(int modelPosition);

    void setModelType(int modelType);

    void setMovableAfterOuterJoins(boolean movableAfterOuterJoins);

    void setNestedModel(IQueryModel nestedModel);

    void setNestedModelIsSubQuery(boolean nestedModelIsSubQuery);

    void setOrderByAdviceMnemonic(int orderByAdviceMnemonic);

    void setOrderByPosition(int orderByPosition);

    void setOrderDescendingByDesignatedTimestampOnly(boolean orderDescendingByDesignatedTimestampOnly);

    void setOrderedJoinModels(IntList that);

    void setOriginatingViewNameExpr(ExpressionNode originatingViewNameExpr);

    void setOuterJoinExpressionClause(ExpressionNode outerJoinExpressionClause);

    void setOuterRefJoinChecked(boolean isOuterRefJoinChecked);

    void setOuterRefWildcardExcluded(boolean isOuterRefWildcardExcluded);

    void setPivotGroupByColumnHasNoAlias(boolean pivotGroupByColumnHasNoAlias);

    void setPostJoinWhereClause(ExpressionNode postJoinWhereClause);

    void setSampleBy(ExpressionNode sampleBy);

    void setSampleBy(ExpressionNode sampleBy, ExpressionNode sampleByUnit);

    void setSampleByFill(ObjList<ExpressionNode> fill);

    void setSampleByFromTo(ExpressionNode from, ExpressionNode to);

    void setSampleByOffset(ExpressionNode sampleByOffset);

    void setSampleByTimezoneName(ExpressionNode sampleByTimezoneName);

    void setScalarExpiryRead(boolean isScalarExpiryRead);

    void setSelectModelType(int selectModelType);

    void setSelectTranslation(boolean isSelectTranslation);

    void setSetOperationType(int setOperationType);

    void setShowCreateDatabaseInclude(int includeMask);

    void setShowKind(int showKind);

    void setSubsample(ExpressionNode subsample, int position);

    void setSkipped(boolean skipped);

    void setStandaloneUnnest(boolean standaloneUnnest);

    void setTableId(int id);

    void setTableNameExpr(ExpressionNode tableNameExpr);

    void setTableNameFunction(RecordCursorFactory function);

    void setTimestamp(ExpressionNode timestamp);

    void setTimestampColumnIndex(int index);

    void setTimestampOffsetAlias(CharSequence alias);

    void setTimestampOffsetUnit(char unit);

    void setTimestampOffsetValue(int value);

    void setTimestampSourceColumn(CharSequence col);

    void setUnionModel(IQueryModel unionModel);

    void setUnnestOrdinality(boolean unnestOrdinality);

    void setUpdateTableToken(TableToken tableName);

    void setViewNameExpr(ExpressionNode viewNameExpr);

    void setWhereClause(ExpressionNode whereClause);

    int getFullJoinCoalescedTagCount();

    int getFullJoinCoalescedTagIndex(CharSequence name);

    ExpressionNode getFullJoinTagMasterExpr(int index);

    CharSequence getFullJoinTagName(int index);

    ExpressionNode getFullJoinTagSlaveExpr(int index);

    boolean hasFullJoinCoalescedTags();

    boolean isFullJoinCoalescedTag(CharSequence name);

    void moveFullJoinCoalescedTagsFrom(IQueryModel source);

    void setFullJoinTagSlaveExpr(int index, ExpressionNode slaveExpr);

    void setWrittenInView(boolean isWrittenInView);

    /**
     * Detaches the table-name function this model owns and hands it to the caller. A non-null
     * {@link #getTableNameFunction()} means the current compiler attempt still owns the factory,
     * so code generation takes it here when ownership moves to a returned or enclosing
     * {@link RecordCursorFactory}. The slot is empty afterwards, which keeps any later cleanup
     * sweep from closing a factory the caller now owns.
     * <p>
     * The getter stays available for optimiser metadata inspection; only ownership transfer goes
     * through this method.
     *
     * @return the factory this model owned, or null when it owns none
     */
    default RecordCursorFactory takeTableNameFunction() {
        final RecordCursorFactory tableNameFunction = getTableNameFunction();
        setTableNameFunction(null);
        return tableNameFunction;
    }

    void toSink0(CharSink<?> sink, boolean joinSlave, boolean showOrderBy);

    String toString0();

    void updateColumnAliasIndexes();

    boolean windowStopPropagate();
}
