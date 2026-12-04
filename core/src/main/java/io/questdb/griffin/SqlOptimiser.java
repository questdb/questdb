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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.engine.functions.catalogue.AllTablesFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowDateStyleCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowDefaultTransactionReadOnlyCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowMaxIdentifierLengthCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowParametersCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowSearchPathCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowServerVersionNumCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowStandardConformingStringsCursorFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowTimeZoneFactory;
import io.questdb.griffin.engine.functions.catalogue.ShowTransactionIsolationLevelCursorFactory;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.date.TimestampFloorFromOffsetUtcFunctionFactory;
import io.questdb.griffin.engine.functions.date.ToUTCTimestampFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.join.NullRecordFactory;
import io.questdb.griffin.engine.table.ShowColumnsRecordCursorFactory;
import io.questdb.griffin.engine.table.ShowPartitionsRecordCursorFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.HorizonJoinContext;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.JoinContext;
import io.questdb.griffin.model.PivotForColumn;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelWrapper;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.model.WindowJoinContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BoolList;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Decimals;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntLongHashMap;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.IntSortedList;
import io.questdb.std.LowerCaseAsciiCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.Transient;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static io.questdb.griffin.SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION;
import static io.questdb.griffin.SqlCodeGenerator.joinsRequiringTimestamp;
import static io.questdb.griffin.SqlKeywords.*;
import static io.questdb.griffin.model.ExpressionNode.*;
import static io.questdb.griffin.model.IQueryModel.*;
import static io.questdb.std.GenericLexer.unquote;
import static io.questdb.std.Numbers.IPv4_NULL;

public class SqlOptimiser implements Mutable {
    public static final int REWRITE_STATUS_FORCE_INNER_MODEL = 64;
    public static final int REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE = 32;
    public static final int REWRITE_STATUS_USE_DISTINCT_MODEL = 16;
    public static final int REWRITE_STATUS_USE_GROUP_BY_MODEL = 4;
    public static final int REWRITE_STATUS_USE_HORIZON_JOIN_MODE = 256;
    public static final int REWRITE_STATUS_USE_INNER_MODEL = 1;
    public static final int REWRITE_STATUS_USE_OUTER_MODEL = 8;
    public static final int REWRITE_STATUS_USE_WINDOW_JOIN_MODE = 128;
    public static final int REWRITE_STATUS_USE_WINDOW_MODEL = 2;
    static final String LATERAL_COUNT_MARKER_PREFIX = "__qdb_count_marker__";
    // stands for the outputs of a column of a projection that every read of the view needs, see
    // addSameModelReaderOrigins()
    private static final IntHashSet EVERY_OUTPUT = new IntHashSet();
    private static final int JOIN_OP_AND = 2;
    private static final int JOIN_OP_EQUAL = 1;
    private static final int JOIN_OP_OR = 3;
    private static final int JOIN_OP_REGEX = 4;
    // The most entries the propagation of the columns of a query in kept-whole mode adds to its sets of outputs and of
    // columns reached, see takeKeptWholeWork(). A SELECT list whose columns each read the one before it and the nested
    // model gives column i the outputs of the columns after it, so the entries grow with the square of the columns.
    // Past the limit, the propagation no longer knows which outputs a column serves, so it keeps whole every sub-query
    // it has yet to decide on, see emitKeptWholeProjection(): the dependencies of the view then lend, marked, every
    // column such a sub-query computes, those no read of the view scans included, which the principal that records
    // the view has to be allowed to read. It keeps the work and the memory of the propagation in proportion to the
    // SELECT.
    private static final long KEPT_WHOLE_WORK_LIMIT = 1L << 20;
    // Rewriters that break the 1:1 relationship between baseModel rows and
    // the rows the outer LIMIT counts: DISTINCT and GROUP BY drop rows
    // (SAMPLE BY is encoded as GROUP BY); WINDOW preserves the count but
    // depends on seeing the full input frame to compute its functions.
    // rewriteSelectClause0() sets REWRITE_STATUS_USE_HORIZON_JOIN_MODE for
    // every HORIZON JOIN, with or without aggregates. With aggregates, a
    // HORIZON JOIN runs as a GROUP BY, keyed or not, so it drops rows.
    // Without aggregates, it emits one row per left-hand row and offset, so
    // a row-count limit at the base cursor would count left-hand rows, not
    // the output rows that the outer LIMIT counts. When any of them sits
    // between the outer LIMIT and baseModel, pushDownLimitAdvice must not
    // propagate the limit to baseModel: for the rewriters that drop rows, a
    // row-count limit at the base cursor produces fewer post-rewrite rows
    // than the outer LIMIT requested. WINDOW JOIN is intentionally excluded:
    // it preserves the master side's row count and order, and the rewrite
    // path enforces translationIsRedundant for it (see the assertion on
    // the WINDOW_JOIN branch below), so it never reaches this push-down.
    private static final int LIMIT_PUSH_DOWN_ROW_COUNT_BLOCKERS =
            REWRITE_STATUS_USE_DISTINCT_MODEL
                    | REWRITE_STATUS_USE_GROUP_BY_MODEL
                    | REWRITE_STATUS_USE_HORIZON_JOIN_MODE
                    | REWRITE_STATUS_USE_WINDOW_MODEL;
    private static final Log LOG = LogFactory.getLog(SqlOptimiser.class);
    private static final String LONG_MAX_VALUE_STR = "" + Long.MAX_VALUE;
    // Maximum depth of nested window functions (e.g., sum(sum(row_number() OVER ()) OVER ()) OVER () is 3 levels)
    private static final int MAX_WINDOW_FUNCTION_NESTING_DEPTH = 8;
    private static final int NOT_OP_AND = 2;
    private static final int NOT_OP_EQUAL = 8;
    private static final int NOT_OP_GREATER = 4;
    private static final int NOT_OP_GREATER_EQ = 5;
    private static final int NOT_OP_LESS = 6;
    private static final int NOT_OP_LESS_EQ = 7;
    private static final int NOT_OP_NOT = 1;
    private static final int NOT_OP_NOT_EQ = 9;
    private static final int NOT_OP_OR = 3;
    private static final String NULL_REJECTING_PROBE_COLUMN = "__qdb_null_probe";
    // marks a column of a projection whose readers of the nested model reachedNestedReaders() is collecting
    private static final IntHashSet REACHED_NESTED_READERS_PENDING = new IntHashSet();
    // these are bit flags
    private static final int SAMPLE_BY_REWRITE_NO_WRAP = 0;
    private static final int SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES = 2;

    private static final int SAMPLE_BY_REWRITE_WRAP_REMOVE_TIMESTAMP = 1;
    // The aggregates whose state keeps its size whatever rows they read, see hasFixedSizeState().
    private static final LowerCaseAsciiCharSequenceHashSet fixedSizeStateGroupByFunctions = new LowerCaseAsciiCharSequenceHashSet();
    private static final IntHashSet flexColumnModelTypes = new IntHashSet();
    // list of join types that don't support all optimisations (e.g., pushing table-specific predicates to both left and right table)
    private static final IntHashSet joinBarriers;
    // list of join types where transitive filters should not be pushed to slave (would break time frame cursor support)
    private static final IntHashSet joinFilterBarriers;
    private static final CharSequenceIntHashMap joinOps = new CharSequenceIntHashMap();
    private static final IntHashSet limitTypes = new IntHashSet();
    private static final CharSequenceIntHashMap notOps = new CharSequenceIntHashMap();
    private static final CharSequenceHashSet nullConstants = new CharSequenceHashSet();
    /**
     * Aggregates whose answer depends on the order their base hands rows over in. Read by
     * {@link #hasOrderedGroupByFunc(ExpressionNode)}, which raises the model's order-by mnemonic to
     * ORDER_BY_REQUIRED so an ORDER BY below is preserved rather than elided.
     * <p>
     * This is the WEAKER of the two order-sensitivity registries in the engine, and the difference is
     * deliberate. The stronger one is {@link FunctionFactory#requiresAscendingDesignatedTimestamp()},
     * indexed by name in {@link FunctionFactoryCache#isAscendingTimestampOrdered(CharSequence)} and
     * declared today by twap() and sparkline() only. A function that declares it will have the order
     * OBTAINED for it - the requirement restated on the base so the planner picks an ordered plan, or
     * failing that a sort - because those two integrate across adjacent rows and refuse a base that
     * does not provide the order.
     * <p>
     * The four names below do not refuse. Over a base that concatenates rather than merges they return
     * the first or last row of the concatenation, which is not the earliest or latest in time - master
     * does the same, and so does this release. Declaring the stronger flag on them would repair that,
     * and was measured: it turns first()/last() over a UNION ALL into a merge, costs a sort over the
     * aggregate for a keyed GROUP BY or LATEST ON base, and retains the base's designated timestamp in
     * the projection of EVERY first()/last() query in the product - an extra column read on the most
     * common aggregate shape in a time-series database, for which SqlOptimiserTest carries eight
     * assertions that exist to pin the narrow projection. That is a behaviour and performance change to
     * a surface far wider than the ordering corrections this registry pair came out of, so it is a
     * decision of its own rather than a detail of one. See
     * ScanDirectionContractTest#testFirstAndLastOverUnionAllDisagreeWithTheOrderedForm, which pins what
     * they do today so the gap stays measured rather than assumed.
     */
    private final static LowerCaseAsciiCharSequenceHashSet orderedGroupByFunctions;
    // Test-only observability for the propagation of the columns of a query in kept-whole mode: the entries it adds to
    // the sets of outputs of the columns and of the columns they reach, see takeKeptWholeWork(). Tests read it on the
    // thread that ran the compile and assert on deltas.
    private static long keptWholeOriginAddCount;
    // Test-only observability for the release of the memory of the propagation of the columns of a query in
    // kept-whole mode: when set, receives each container the propagation fills and each map and set it takes from its
    // pools, see releaseKeptWholeMemory().
    private static volatile Consumer<Object> keptWholePoolListener;
    protected final ObjList<CharSequence> literalCollectorANames = new ObjList<>();
    private final CharacterStore characterStore;
    private final IntList clausesToSteal = new IntList();
    private final ColumnPrefixEraser columnPrefixEraser = new ColumnPrefixEraser();
    private final CairoConfiguration configuration;
    private final CharSequenceIntHashMap constNameToIndex = new CharSequenceIntHashMap();
    private final CharSequenceObjHashMap<ExpressionNode> constNameToNode = new CharSequenceObjHashMap<>();
    private final CharSequenceObjHashMap<CharSequence> constNameToToken = new CharSequenceObjHashMap<>();
    private final ObjectPool<JoinContext> contextPool;
    private final ObjectPool<SqlExecutionRequirements> deferredRequirementsPool = new ObjectPool<>(SqlExecutionRequirements::new, 4);
    private final IntHashSet deletedContexts = new IntHashSet();
    private final ObjectPool<ExpressionNode> expressionNodePool;
    private final FunctionParser functionParser;
    private final ObjectPool<WindowExpression> windowExpressionPool;
    // list of group-by-model-level expressions with prefixes
    // we've to use it because group by is likely to contain rewritten/aliased expressions that make matching input expressions by pure AST unreliable
    private final ObjList<CharSequence> groupByAliases = new ObjList<>();
    private final ObjList<ExpressionNode> groupByNodes = new ObjList<>();
    // Scratch state of rejectDuplicateGroupingSets()
    private final ObjList<CharSequence> groupingSetBareKeyQualifiedForms = new ObjList<>();
    private final CharSequenceHashSet groupingSetCanonicalForms = new CharSequenceHashSet();
    private final IntList groupingSetClassIds = new IntList();
    private final LowerCaseCharSequenceIntHashMap groupingSetKeyClassMap = new LowerCaseCharSequenceIntHashMap();
    private final IntList groupingSetKeyClasses = new IntList();
    private final StringSink groupingSetSink = new StringSink();
    // Window literals that use an alias naming the column only in the inner virtual model, paired with
    // the translating model name of the same column. See rewriteSelectClause0().
    private final ObjList<CharSequence> innerAliasWindowLiteralNames = new ObjList<>();
    private final ObjList<ExpressionNode> innerAliasWindowLiterals = new ObjList<>();
    // Collects inner window models for nested window functions (e.g., sum(row_number() OVER ()) OVER ())
    private final ObjList<IQueryModel> innerWindowModels = new ObjList<>();
    private final ObjectPool<IntHashSet> intHashSetPool = new ObjectPool<>(IntHashSet::new, 16);
    private final ObjList<JoinContext> joinClausesSwap1 = new ObjList<>();
    private final ObjList<JoinContext> joinClausesSwap2 = new ObjList<>();
    private final ObjectPool<LowerCaseCharSequenceObjHashMap<IntHashSet>> keptWholeOriginMapPool = new ObjectPool<>(LowerCaseCharSequenceObjHashMap::new, 16);
    // the sets of outputs recordKeptWholeOrigins() makes for a column of its own, see KeptWholeOrigins
    private final ObjectPool<KeptWholeOrigins> keptWholeOriginsPool = new ObjectPool<>(KeptWholeOrigins::new, 16);
    // the sets the propagation in kept-whole mode fills, see nextKeptWholeSet(): a pool of its own, of which no other
    // code keeps a set, so that releaseKeptWholeMemory() frees them
    private final ObjectPool<IntHashSet> keptWholeSetPool = new ObjectPool<>(IntHashSet::new, 16);
    private final LowerCaseCharSequenceIntHashMap lateralCountCarrierRefCounts = new LowerCaseCharSequenceIntHashMap(8, 0.4, 0);
    private final LowerCaseCharSequenceObjHashMap<ExpressionNode> lateralCountTemplateMap = new LowerCaseCharSequenceObjHashMap<>();
    private final LateralJoinRewriter lateralJoinRewriter;
    private final LiteralCheckingVisitor literalCheckingVisitor = new LiteralCheckingVisitor();
    private final LiteralCollector literalCollector = new LiteralCollector();
    private final IntHashSet literalCollectorAIndexes = new IntHashSet();
    private final IntHashSet literalCollectorBIndexes = new IntHashSet();
    private final ObjList<CharSequence> literalCollectorBNames = new ObjList<>();
    private final LiteralRewritingVisitor literalRewritingVisitor = new LiteralRewritingVisitor();
    private final int maxRecursion;
    private final AtomicInteger nonAggSelectCount = new AtomicInteger(0);
    // Per-level master-nulling-join anchors filled by precomputeNullingJoinAnchors for O(1) lookups.
    // By exec position: model index of the last master-nulling join strictly after it, or -1.
    private final IntList nullingAnchorByExecPos = new IntList();
    // By model position: model index of the outermost master-nulling join strictly after it, or -1.
    private final IntList nullingAnchorByModelPos = new IntList();
    // Inverse permutation of getOrderedJoinModels(): model index -> execution-order position.
    private final IntList nullingExecPosByModel = new IntList();
    private final ObjList<ExpressionNode> orderByAdvice = new ObjList<>();
    private final IntSortedList orderingStack = new IntSortedList();
    private final Path path;
    // Shared with SqlParser (wired by SqlCompilerImpl): for each table, the metadata version the parser read an
    // EXPIRE ROWS policy at while a policy change was in flight. enumerateColumns rejects the compile when the
    // reader opens a different version. Null when the optimiser has no paired parser (some unit tests); the
    // check skips itself then.
    private IntLongHashMap pendingExpiryReadVersions;
    private final LowerCaseCharSequenceHashSet pivotAliasMap = new LowerCaseCharSequenceHashSet();
    private final LowerCaseCharSequenceIntHashMap pivotAliasSequenceMap = new LowerCaseCharSequenceIntHashMap();
    // the PIVOT IN subqueries of the statement being compiled, until code generation wraps its plan
    // in a PivotInListCheckFactory that takes them over
    private final ObjList<PivotInListCheck> pivotInListChecks = new ObjList<>();
    private final LowerCaseCharSequenceIntHashMap pivotFuseAliasMap = new LowerCaseCharSequenceIntHashMap();
    private final IntList pivotFuseRefCounts = new IntList();
    private final IntHashSet postFilterRemoved = new IntHashSet();
    private final ObjList<IntHashSet> postFilterTableRefs = new ObjList<>();
    private final ObjectPool<QueryColumn> queryColumnPool;
    private final ObjectPool<QueryModel> queryModelPool;
    // Reusable hash set for collecting referenced column aliases during pass-through optimization
    private final LowerCaseCharSequenceHashSet referencedAliasesSet = new LowerCaseCharSequenceHashSet();
    private final ArrayDeque<ExpressionNode> sqlNodeStack = new ArrayDeque<>();
    // Second stack, separate from sqlNodeStack because some operations
    // call methods that clear and reuse sqlNodeStack.
    private final ArrayDeque<ExpressionNode> sqlNodeStack2 = new ArrayDeque<>();
    // Depth-indexed pool of reservation namespaces for the SUBSAMPLE wildcard mirror
    // (chooseSubsampleKeepAlias / resolveWildcardSubsampleTimestampAlias): scope 0 is the projection
    // being desugared, scope d+1 is the isolated namespace of the subquery/CTE wrapper nested d+1
    // levels below it, mirrored ahead of rewriteSelectClause's wildcard expansion. The list grows
    // lazily to the deepest wrapper nesting seen and is never shrunk.
    private final ObjList<SubsampleNameScope> subsampleNameScopes = new ObjList<>();
    private final ObjList<RecordCursorFactory> tableFactoriesInFlight = new ObjList<>();
    // What the creation of each entry of tableFactoriesInFlight recorded instead of rejecting, at the same
    // index, or null, see checkDeferredViewMetadataRequirements().
    private final ObjList<SqlExecutionRequirements> tableFactoryDeferredRequirementsInFlight = new ObjList<>();
    // The model each entry of tableFactoriesInFlight hangs on, at the same index. A factory that is
    // still its model's table name function has no owner yet: code generation detaches the ones it
    // takes over.
    private final ObjList<IQueryModel> tableFactoryModelsInFlight = new ObjList<>();
    private final FlyweightCharSequence tableLookupSequence = new FlyweightCharSequence();
    private final IntHashSet tablesSoFar = new IntHashSet();
    private final LowerCaseCharSequenceObjHashMap<CharSequence> tempAliasRewriteMap = new LowerCaseCharSequenceObjHashMap<>();
    private final BoolList tempBoolList = new BoolList();
    private final CharSequenceHashSet tempCharSequenceHashSet = new CharSequenceHashSet();
    private final ObjList<QueryColumn> tempColumns = new ObjList<>();
    private final ObjList<QueryColumn> tempColumns2 = new ObjList<>();
    private final IntList tempCrossIndexes = new IntList();
    private final IntList tempCrosses = new IntList();
    private final LowerCaseCharSequenceIntHashMap tempCursorAliasSequenceMap = new LowerCaseCharSequenceIntHashMap();
    private final LowerCaseCharSequenceObjHashMap<QueryColumn> tempCursorAliases = new LowerCaseCharSequenceObjHashMap<>();
    private final ObjList<ExpressionNode> tempExprs = new ObjList<>();
    private final IntHashSet tempIntHashSet = new IntHashSet();
    private final IntList tempIntList = new IntList();
    private final ObjHashSet<IQueryModel> tempJoinTreeColumnModels = new ObjHashSet<>();
    // the models hasSampleByFill() has visited
    private final ObjHashSet<IQueryModel> tempSampleByFillModels = new ObjHashSet<>();
    // the top-down columns of the first branch of a set operation by their position, see addSameModelOutputPositions()
    private final ObjList<QueryColumn> tempTopDownColumns = new ObjList<>();
    private final StringSink tmpStringSink = new StringSink();
    private final PostOrderTreeTraversalAlgo traversalAlgo;
    private final ObjList<CharSequence> trivialExpressionCandidates = new ObjList<>();
    private final TrivialExpressionVisitor trivialExpressionVisitor = new TrivialExpressionVisitor();
    private final LowerCaseCharSequenceIntHashMap trivialExpressions = new LowerCaseCharSequenceIntHashMap();
    // Pool of ObjList<QueryColumn> for windowFunctionHashMap values (to avoid allocations)
    private final ObjectPool<ObjList<QueryColumn>> windowColumnListPool = new ObjectPool<>(ObjList::new, 16);
    // Hash map for O(1) window function deduplication lookup: hash -> list of QueryColumns with that hash
    private final IntObjHashMap<ObjList<QueryColumn>> windowFunctionHashMap = new IntObjHashMap<>();
    // While non-null, rewriteTopLevelLiteralsToFunctions() records the name and position of each bare name in
    // the query's own text that it reads as a call to a zero-argument function; see setBareNoArgCallSink().
    private ObjList<String> bareNoArgCallNames;
    private IntList bareNoArgCallPositions;
    private int defaultAliasCount = 0;
    // set by propagateTopDownColumns0 for the nested model it recurses into: the rows of that model reach a
    // consumer that only needs their distinct values (see isDistinctKeysConsumer)
    private boolean distinctKeysOnlyForNested;
    private ObjList<JoinContext> emittedJoinClauses;
    // Index of the SUBSAMPLE mirror scope currently reserving names; 0 outside a wrapper walk.
    private int subsampleNameScopeDepth;
    // True when the current join level contains a non-equi RIGHT/FULL OUTER join that
    // homogenizeCrossJoins turns into a CROSS_RIGHT/CROSS_FULL and reorderTables appends last. Such a
    // join NULL-extends tables that execute before it, but masterNullingJoinIndex (model order) cannot
    // see the reorder, so analyseEquals defers single-table WHERE predicates to the exec-order-aware
    // assignFilters instead of pushing them down eagerly. Filled by precomputeHasNonEquiNullingJoin.
    private boolean hasNonEquiNullingJoin;
    // True when moveWhereInsideSubQueries has pushed down at least one and_offset wrapper, so
    // rebuildStrandedAndOffsets may find one in a post-join filter.
    private boolean hasOptimiserAndOffsets;
    // True when the order the outermost optimise() required of the result of the query changed its plan, see
    // hasTopLevelOrderChangedPlan().
    private boolean hasTopLevelOrderChangedPlan;
    // True while emitKeptWholeProjection() collects the join models the columns of a projection reach, which
    // addTopDownColumn() then records rather than gives a column.
    private boolean isKeptWholeDryRun;
    // True when the execution-order anchors are valid (ordered join models are a full permutation).
    private boolean isNullingExecOrderValid;
    // True once optimiseOrderBy() has dropped the ORDER BY of a model outside the sub-queries of expressions, see
    // isOrderByCleared().
    private boolean isOrderByCleared;
    // True while optimiseOrderBy() keeps the ORDER BY of every model outside the sub-queries of expressions, see
    // setOrderByKept().
    private boolean isOrderByKept;
    // True while the columns of a query propagate in kept-whole mode, see setSubQueryKeptWhole(), and, set by
    // the caller, until optimise() starts.
    private boolean isSubQueryKeptWhole;
    // Whether the optimiser optimises a sub-query nested in a PIVOT IN subquery that derives an ordinary
    // view's metadata, see optimiseExpressionModels()
    private boolean isViewMetadataCheckDeferred;
    // While the columns of a query propagate in kept-whole mode, see setSubQueryKeptWhole(): the index of each column
    // of the projection of a VIRTUAL model, by alias, see addSameModelReaderOrigins(). This and the other containers
    // the propagation fills grow with the projections it walks, and start over once it ends, see
    // releaseKeptWholeMemory().
    private LowerCaseCharSequenceIntHashMap keptWholeColumnIndexes = new LowerCaseCharSequenceIntHashMap();
    // per column of the projection emitKeptWholeProjection() emits, the join models of its nested model the column
    // reaches
    private ObjList<IntHashSet> keptWholeColumnJoins = new ObjList<>();
    // and the outputs of the view the column serves, null when every read of the view needs it
    private ObjList<IntHashSet> keptWholeColumnOrigins = new ObjList<>();
    // the outputs of the view the projection column emitKeptWholeProjection() emits serves, null otherwise
    private IntHashSet keptWholeEmittedOrigins;
    // the outputs of the view whose columns need a join model, see collectWithholdingOutputs(), a set of
    // keptWholeSetPool while the columns of a query propagate in kept-whole mode, null otherwise
    private IntHashSet keptWholeNeededBy;
    // the sets of outputs collectWithholdingOutputs() has added to keptWholeNeededBy
    private ObjHashSet<IntHashSet> keptWholeNeededOrigins = new ObjHashSet<>();
    // per model, the outputs of the view each top-down column serves, see recordKeptWholeOrigins()
    private ObjObjHashMap<IQueryModel, LowerCaseCharSequenceObjHashMap<IntHashSet>> keptWholeOrigins = new ObjObjHashMap<>();
    // the number of outputs of the view while the columns of a query propagate in kept-whole mode
    private int keptWholeOutputCount;
    // the models whose columns are the outputs of the view: its SELECT and the branches of its set operation
    private ObjHashSet<IQueryModel> keptWholeOutputLayers = new ObjHashSet<>();
    // per column of the projection of a VIRTUAL model, the columns of the projection that read the nested model it
    // reaches through the columns of the model it reads, see reachedNestedReaders()
    private ObjList<IntHashSet> keptWholeReachedReaders = new ObjList<>();
    // per column of the projection of a VIRTUAL model, its outputs with those of the columns that read it, see
    // addSameModelReaderOrigins(): null when no column reads it, and EVERY_OUTPUT when every read needs it
    private ObjList<IntHashSet> keptWholeReaderOrigins = new ObjList<>();
    // the outputs of the view the columns of a projection serve, see collectWithholdingOutputs(), a set of
    // keptWholeSetPool while the columns of a query propagate in kept-whole mode, null otherwise
    private IntHashSet keptWholeServedBy;
    // the sets of outputs collectWithholdingOutputs() has added to keptWholeServedBy
    private ObjHashSet<IntHashSet> keptWholeServedOrigins = new ObjHashSet<>();
    // the join models of projectionJoinHolder that addTopDownColumn() gives no column of the projection
    private IntHashSet keptWholeWithheldJoins = new IntHashSet();
    // the entries the propagation in kept-whole mode has added to its sets, see takeKeptWholeWork()
    private long keptWholeWork;
    private OperatorExpression opAnd;
    private OperatorExpression opGeq;
    private OperatorExpression opLt;
    // Number of optimise() calls in progress: optimiseExpressionModels() calls optimise() for each sub-query
    // used in an expression.
    private int optimiseDepth;
    // True while optimise() runs on a sub-query that belongs to the SQL of a regular view inlined into the
    // query, rather than to the query's own text; see optimiseExpressionModels().
    private boolean optimisingViewText;
    private boolean pivotFuseFailed;
    private IQueryModel pivotFuseProjection;
    private CharSequence pivotFuseProjectionAlias;
    private CharSequence pivotFuseSourceAlias;
    // While set, preparePivotForSelectSubquery() records the values each PIVOT IN sub-query returns.
    private SqlUtil.ViewCompileRecord pivotInValueRecorder;
    // While set, preparePivotForSelectSubquery() takes the values of the PIVOT IN sub-queries from it, in the
    // order a compile of the same SELECT recorded them, instead of running the sub-queries again.
    private SqlUtil.ViewCompileRecord pivotInValueSource;
    // The nested model emitKeptWholeProjection() emits a projection to, and null otherwise. addTopDownColumn()
    // gives no column of the projection to its join models in keptWholeWithheldJoins.
    private IQueryModel projectionJoinHolder;
    private CharSequence tempColumnAlias;
    private IQueryModel tempQueryModel;

    public SqlOptimiser(
            CairoConfiguration configuration,
            CharacterStore characterStore,
            ObjectPool<ExpressionNode> expressionNodePool,
            ObjectPool<WindowExpression> windowExpressionPool,
            ObjectPool<QueryColumn> queryColumnPool,
            ObjectPool<QueryModel> queryModelPool,
            ObjectPool<QueryModelWrapper> queryModelWrapperPool,
            PostOrderTreeTraversalAlgo traversalAlgo,
            FunctionParser functionParser,
            Path path
    ) {
        this.configuration = configuration;
        this.expressionNodePool = expressionNodePool;
        this.characterStore = characterStore;
        this.traversalAlgo = traversalAlgo;
        this.queryModelPool = queryModelPool;
        this.queryColumnPool = queryColumnPool;
        this.functionParser = functionParser;
        this.windowExpressionPool = windowExpressionPool;
        this.contextPool = new ObjectPool<>(JoinContext.FACTORY, configuration.getSqlJoinContextPoolCapacity());
        this.path = path;
        this.maxRecursion = configuration.getSqlWindowMaxRecursion();
        this.lateralJoinRewriter = new LateralJoinRewriter(
                characterStore,
                pivotAliasMap,
                pivotAliasSequenceMap,
                expressionNodePool,
                queryColumnPool,
                queryModelPool,
                queryModelWrapperPool,
                windowExpressionPool,
                sqlNodeStack,
                sqlNodeStack2,
                functionParser,
                tempExprs,
                groupByNodes,
                orderByAdvice,
                tempIntList,
                tempAliasRewriteMap,
                trivialExpressionCandidates,
                innerWindowModels,
                tempColumns2
        );
        initialiseOperatorExpressions();
    }

    /**
     * Checks if an alias appears in the columns and function args of a model.
     * <p>
     * Consider a query:<br>
     * (select x1, sum(x1) from (select x as x1 from y))<br>
     * If you were to move lift the column from the RHS to the LHS, you might get:<br>
     * (select x x1, sum(x1) from y)<br>
     * Now x1 is invalid.
     */
    public static boolean aliasAppearsInFuncArgs(IQueryModel model, CharSequence alias, ArrayDeque<ExpressionNode> sqlNodeStack) {
        if (model == null) {
            return false;
        }
        boolean appearsInArgs = false;
        ObjList<QueryColumn> modelColumns = model.getColumns();
        for (int i = 0, n = modelColumns.size(); i < n; i++) {
            QueryColumn col = modelColumns.get(i);
            switch (col.getAst().type) {
                case FUNCTION:
                case OPERATION:
                    appearsInArgs |= searchExpressionNodeForAlias(col.getAst(), alias, sqlNodeStack);
                    break;
            }
        }
        return appearsInArgs;
    }

    /**
     * Returns the number of entries the propagation of the columns of a query in kept-whole mode has added to the sets
     * of outputs of the columns, and of the columns they reach, since class load, see
     * {@link #setSubQueryKeptWhole(boolean)}. Capture it before a compile and assert on the delta afterwards.
     *
     * @return count of entries added to the sets of the propagation
     */
    @TestOnly
    public static long getKeptWholeOriginAddCountForTesting() {
        return keptWholeOriginAddCount;
    }

    /**
     * True when any column of {@code model} calls an aggregate that needs its base in ascending
     * designated-timestamp order - twap(), sparkline(). Asked before the functions are built, by both the
     * optimiser (to restate the ordering requirement so an ordered plan is chosen) and the code generator
     * (to sort when no ordered plan exists). See
     * {@link FunctionFactory#requiresAscendingDesignatedTimestamp()}.
     */
    public static boolean hasAscendingTimestampGroupByFunc(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            FunctionFactoryCache functionFactoryCache,
            ObjList<QueryColumn> columns
    ) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (hasAscendingTimestampGroupByFunc(sqlNodeStack, functionFactoryCache, columns.getQuick(i).getAst())) {
                return true;
            }
        }
        return false;
    }

    public static boolean hasAscendingTimestampGroupByFunc(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            FunctionFactoryCache functionFactoryCache,
            ExpressionNode node
    ) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal, as hasGroupByFunc below
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                switch (node.type) {
                    case LITERAL:
                        node = null;
                        continue;
                    case FUNCTION:
                        if (functionFactoryCache.isAscendingTimestampOrdered(node.token)) {
                            return true;
                        }
                        // fall through to traverse rhs and args
                    default:
                        for (int i = 0, n = node.args.size(); i < n; i++) {
                            sqlNodeStack.add(node.args.getQuick(i));
                        }
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                        break;
                }

                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return false;
    }

    public static boolean hasGroupByFunc(ArrayDeque<ExpressionNode> sqlNodeStack, FunctionFactoryCache functionFactoryCache, ExpressionNode node) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                switch (node.type) {
                    case LITERAL:
                        node = null;
                        continue;
                    case FUNCTION:
                        if (functionFactoryCache.isGroupBy(node.token)) {
                            return true;
                        }
                        // fall through to traverse rhs and args
                    default:
                        for (int i = 0, n = node.args.size(); i < n; i++) {
                            sqlNodeStack.add(node.args.getQuick(i));
                        }
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                        break;
                }

                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return false;
    }

    @TestOnly
    public static IQueryModel replaceAndTransferDependentsForTesting(IQueryModel oldModel, IQueryModel newModel) {
        return replaceAndTransferDependents(oldModel, newModel);
    }

    /**
     * Sets the listener that receives each container the propagation of the columns of a query in kept-whole mode
     * fills, as the propagation starts, and each map and set it takes from its pools, see
     * {@link #setSubQueryKeptWhole(boolean)}, or clears it with null. Tests hold the objects weakly to check that no
     * compiler keeps them once the propagation has ended, and make the listener throw to fail the propagation.
     *
     * @param listener the listener, called on the thread that compiles the query, or null
     */
    @TestOnly
    public static void setKeptWholePoolListenerForTesting(@Nullable Consumer<Object> listener) {
        keptWholePoolListener = listener;
    }

    public void clear() {
        freePivotInListChecks();
        clearConstNameMaps();
        contextPool.clear();
        intHashSetPool.clear();
        joinClausesSwap1.clear();
        joinClausesSwap2.clear();
        literalCollectorAIndexes.clear();
        literalCollectorBIndexes.clear();
        literalCollectorANames.clear();
        literalCollectorBNames.clear();
        defaultAliasCount = 0;
        hasNonEquiNullingJoin = false;
        hasOptimiserAndOffsets = false;
        hasTopLevelOrderChangedPlan = false;
        isNullingExecOrderValid = false;
        isOrderByCleared = false;
        isOrderByKept = false;
        isViewMetadataCheckDeferred = false;
        // optimise() drops the state and the containers of each propagation in kept-whole mode as it ends it, see
        // endKeptWholePropagation(), so a statement finds no propagation to end and nothing of one to clear
        assert keptWholeNeededBy == null : "propagation in kept-whole mode not ended";
        isSubQueryKeptWhole = false;
        keptWholeOriginMapPool.clear();
        keptWholeOriginsPool.clear();
        keptWholeSetPool.clear();
        pivotInValueRecorder = null;
        pivotInValueSource = null;
        nullingAnchorByExecPos.clear();
        nullingAnchorByModelPos.clear();
        nullingExecPosByModel.clear();
        expressionNodePool.clear();
        characterStore.clear();
        tablesSoFar.clear();
        clausesToSteal.clear();
        tempCursorAliases.clear();
        tempCursorAliasSequenceMap.clear();
        tableFactoriesInFlight.clear();
        tableFactoryDeferredRequirementsInFlight.clear();
        tableFactoryModelsInFlight.clear();
        deferredRequirementsPool.clear();
        groupByAliases.clear();
        groupByNodes.clear();
        groupingSetBareKeyQualifiedForms.clear();
        groupingSetCanonicalForms.clear();
        groupingSetClassIds.clear();
        groupingSetKeyClassMap.clear();
        groupingSetKeyClasses.clear();
        groupingSetSink.clear();
        innerAliasWindowLiteralNames.clear();
        innerAliasWindowLiterals.clear();
        innerWindowModels.clear();
        lateralCountCarrierRefCounts.clear();
        lateralCountTemplateMap.clear();
        tempColumnAlias = null;
        tempQueryModel = null;
        tempIntHashSet.clear();
        tempBoolList.clear();
        tempColumns.clear();
        tempColumns2.clear();
        tempCharSequenceHashSet.clear();
        pivotAliasMap.clear();
        pivotAliasSequenceMap.clear();
        pivotFuseAliasMap.clear();
        pivotFuseRefCounts.clear();
        pivotFuseProjection = null;
        pivotFuseProjectionAlias = null;
        pivotFuseSourceAlias = null;
        pivotFuseFailed = false;
        distinctKeysOnlyForNested = false;
        subsampleNameScopeDepth = 0;
        for (int i = 0, n = subsampleNameScopes.size(); i < n; i++) {
            subsampleNameScopes.getQuick(i).clear();
        }
        tmpStringSink.clear();
        clearWindowFunctionHashMap();
        lateralJoinRewriter.clear();
    }

    public void clearConstNameMaps() {
        constNameToIndex.clear();
        constNameToNode.clear();
        constNameToToken.clear();
        tempExprs.clear();
        tempIntList.clear();
    }

    public FunctionFactoryCache getFunctionFactoryCache() {
        return functionParser.getFunctionFactoryCache();
    }

    public boolean hasOrderedGroupByFunc(ExpressionNode node) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                switch (node.type) {
                    case LITERAL:
                        node = null;
                        continue;
                    case FUNCTION:
                        if (node.token != null && orderedGroupByFunctions.contains(node.token)) {
                            return true;
                        }
                        // fall through to traverse rhs and args
                    default:
                        for (int i = 0, n = node.args.size(); i < n; i++) {
                            sqlNodeStack.add(node.args.getQuick(i));
                        }
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                        break;
                }

                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return false;
    }

    // Adds the bytes of each row of a column, more, to bytes, see scannedBytesPerRowOfLiterals(): -1 stands for no
    // column, and the sum stops at Integer.MAX_VALUE, which stands for an array, a type the optimiser has not resolved,
    // or more than one column whose values vary in size, see scannedBytesPerRow().
    private static long addScannedBytes(long bytes, long more) {
        if (more < 0) {
            return bytes;
        }
        if (bytes < 0) {
            return more;
        }
        return Math.min(bytes + more, Integer.MAX_VALUE);
    }

    private static boolean allOrderByColumnsPresentIn(IQueryModel src, IQueryModel target) {
        final LowerCaseCharSequenceObjHashMap<QueryColumn> targetMap = target.getAliasToColumnMap();
        final ObjList<QueryColumn> projection = src.getColumns();
        final int columnCount = projection.size();
        // The gate runs before rewriteOrderByPosition / rewriteOrderBy, so normalize each token
        // the way they would before the lookup.
        for (IQueryModel m = src; m != null; m = m.getNestedModel()) {
            final ObjList<ExpressionNode> orderBy = m.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                CharSequence token = orderBy.getQuick(i).token;
                // Positional (ORDER BY 5): the projection column's name. Out-of-range or
                // non-numeric falls through to the name lookup below.
                final char first = token.charAt(0);
                if (first >= '0' && first <= '9') {
                    try {
                        final int position = Numbers.parseInt(token);
                        if (position >= 1 && position <= columnCount) {
                            token = projection.getQuick(position - 1).getName();
                        }
                    } catch (NumericException ignore) {
                        // not a position; fall through to the name lookup
                    }
                }
                // Qualified (ORDER BY t.x): the bare name. Single join model (see caller), so the
                // strip is unambiguous.
                final int dot = Chars.indexOfLastUnquoted(token, '.');
                final CharSequence name = dot > -1 ? token.subSequence(dot + 1, token.length()) : token;
                if (!targetMap.contains(name)) {
                    return false;
                }
            }
        }
        return true;
    }

    // Adds to positions the position in the SELECT of the model of each other output of it the expression of the column
    // at columnPosition reads, a name of an output of the model that names no column of its nested model, as
    // collectSameModelProjectionColumns() tells them apart, and returns whether it reads any. See
    // addSameModelOutputPositions().
    private static boolean collectSameModelOutputPositions(
            @Nullable ExpressionNode node,
            IQueryModel model,
            int columnPosition,
            IntList positions
    ) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL) {
            final IQueryModel nested = model.getNestedModel();
            if (nested != null && nested.getAliasToColumnMap().contains(node.token)) {
                return false;
            }
            final int position = model.getColumnAliasIndex(node.token);
            if (position < 0 || position == columnPosition) {
                return false;
            }
            if (!positions.contains(position)) {
                positions.add(position);
            }
            return true;
        }
        boolean isRead = false;
        if (node.paramCount < 3) {
            isRead = collectSameModelOutputPositions(node.lhs, model, columnPosition, positions);
            isRead |= collectSameModelOutputPositions(node.rhs, model, columnPosition, positions);
        } else {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                isRead |= collectSameModelOutputPositions(node.args.getQuick(i), model, columnPosition, positions);
            }
        }
        return isRead;
    }

    private static boolean columnNotExistsInJoinModels(IQueryModel baseModel, CharSequence columnName) {
        final ObjList<IQueryModel> joinModels = baseModel.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            if (joinModels.getQuick(i).getAliasToColumnMap().contains(columnName)) {
                return false;
            }
        }
        return true;
    }

    private static ExpressionNode concatFilters(
            boolean cairoSqlLegacyOperatorPrecedence,
            ObjectPool<ExpressionNode> expressionNodePool,
            ExpressionNode old,
            ExpressionNode filter
    ) {
        if (old == null) {
            return filter;
        } else {
            OperatorExpression andOp = OperatorExpression.chooseRegistry(cairoSqlLegacyOperatorPrecedence).getOperatorDefinition("and");
            ExpressionNode node = expressionNodePool.next().of(OPERATION, andOp.operator.token, andOp.precedence, filter.position);
            node.paramCount = 2;
            node.lhs = old;
            node.rhs = filter;
            return node;
        }
    }

    private static void extractAndTerms(ExpressionNode node, ObjList<ExpressionNode> terms) {
        if (node.type == ExpressionNode.OPERATION && SqlKeywords.isAndKeyword(node.token)) {
            extractAndTerms(node.lhs, terms);
            extractAndTerms(node.rhs, terms);
        } else {
            terms.add(node);
        }
    }

    // whether a model orders its rows anywhere along its chain, see PivotInListCheck
    private static boolean hasOrderBy(IQueryModel model) {
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            if (m.getOrderBy().size() > 0 || (m.getUnionModel() != null && hasOrderBy(m.getUnionModel()))) {
                return true;
            }
        }
        return false;
    }

    // A SHOW that names an object reads it through the view the context reads table-name functions
    // through, if any, see createShowFactory().
    private static RecordCursorFactory generateShowFactory(
            @NotNull IQueryModel model,
            @NotNull SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            Path path
    ) throws SqlException {
        final SqlExecutionContext.TableFunctionView view = executionContext.getTableFunctionView();
        final RecordCursorFactory tableFactory;
        TableToken tableToken;
        switch (model.getShowKind()) {
            case IQueryModel.SHOW_TABLES:
                tableFactory = new AllTablesFunctionFactory.AllTablesCursorFactory(executionContext.getCairoEngine().getConfiguration());
                break;
            case IQueryModel.SHOW_COLUMNS:
                tableToken = executionContext.getTableTokenIfExists(model.getTableNameExpr().token);
                if (executionContext.getTableStatus(path, tableToken) != TableUtils.TABLE_EXISTS
                        || !executionContext.isTableFunctionVisibleAtCompile(tableToken, view)) {
                    throw SqlException.tableDoesNotExist(model.getTableNameExpr().position, model.getTableNameExpr().token);
                }
                tableFactory = new ShowColumnsRecordCursorFactory(tableToken, model.getTableNameExpr().position, view);
                break;
            case IQueryModel.SHOW_PARTITIONS:
                tableToken = executionContext.getTableTokenIfExists(model.getTableNameExpr().token);
                if (executionContext.getTableStatus(path, tableToken) != TableUtils.TABLE_EXISTS
                        || !executionContext.isTableFunctionVisibleAtCompile(tableToken, view)) {
                    throw SqlException.tableDoesNotExist(model.getTableNameExpr().position, model.getTableNameExpr().token);
                }

                int timestampType;
                try (TableMetadata metadata = executionContext.getCairoEngine().getTableMetadata(tableToken)) {
                    timestampType = metadata.getTimestampType();
                }
                tableFactory = new ShowPartitionsRecordCursorFactory(tableToken, timestampType, model.getTableNameExpr().position, view);
                break;
            case IQueryModel.SHOW_TRANSACTION:
            case IQueryModel.SHOW_TRANSACTION_ISOLATION_LEVEL:
                tableFactory = new ShowTransactionIsolationLevelCursorFactory();
                break;
            case IQueryModel.SHOW_DEFAULT_TRANSACTION_READ_ONLY:
                tableFactory = new ShowDefaultTransactionReadOnlyCursorFactory();
                break;
            case IQueryModel.SHOW_MAX_IDENTIFIER_LENGTH:
                tableFactory = new ShowMaxIdentifierLengthCursorFactory();
                break;
            case IQueryModel.SHOW_STANDARD_CONFORMING_STRINGS:
                tableFactory = new ShowStandardConformingStringsCursorFactory();
                break;
            case IQueryModel.SHOW_SEARCH_PATH:
                tableFactory = new ShowSearchPathCursorFactory();
                break;
            case IQueryModel.SHOW_DATE_STYLE:
                tableFactory = new ShowDateStyleCursorFactory();
                break;
            case IQueryModel.SHOW_TIME_ZONE:
                tableFactory = new ShowTimeZoneFactory();
                break;
            case IQueryModel.SHOW_PARAMETERS:
                tableFactory = new ShowParametersCursorFactory();
                break;
            case IQueryModel.SHOW_SERVER_VERSION:
                tableFactory = new ShowServerVersionCursorFactory();
                break;
            case IQueryModel.SHOW_SERVER_VERSION_NUM:
                tableFactory = new ShowServerVersionNumCursorFactory();
                break;
            case IQueryModel.SHOW_CREATE_DATABASE:
                tableFactory = sqlParserCallback.generateShowCreateDatabaseFactory(model, executionContext, path);
                break;
            case IQueryModel.SHOW_CREATE_TABLE:
                tableFactory = sqlParserCallback.generateShowCreateTableFactory(model, executionContext, path);
                break;
            case IQueryModel.SHOW_CREATE_LIVE_VIEW:
                tableFactory = sqlParserCallback.generateShowCreateLiveViewFactory(model, executionContext, path);
                break;
            case IQueryModel.SHOW_CREATE_MAT_VIEW:
                tableFactory = sqlParserCallback.generateShowCreateMatViewFactory(model, executionContext, path);
                break;
            case IQueryModel.SHOW_CREATE_VIEW:
                tableFactory = sqlParserCallback.generateShowCreateViewFactory(model, executionContext, path);
                break;
            default:
                tableFactory = sqlParserCallback.generateShowSqlFactory(model);
                break;
        }
        return tableFactory;
    }

    // The SHOW statements that list objects or read their metadata, like the functions that declare
    // SqlExecutionRequirements.DISCLOSES_OBJECTS do. Returns null for one that lists no objects.
    private static @Nullable String getObjectDisclosingStatement(int showKind) {
        return switch (showKind) {
            case IQueryModel.SHOW_TABLES -> "SHOW TABLES";
            case IQueryModel.SHOW_COLUMNS -> "SHOW COLUMNS";
            case IQueryModel.SHOW_PARTITIONS -> "SHOW PARTITIONS";
            case IQueryModel.SHOW_CREATE_TABLE -> "SHOW CREATE TABLE";
            case IQueryModel.SHOW_CREATE_VIEW -> "SHOW CREATE VIEW";
            case IQueryModel.SHOW_CREATE_MAT_VIEW -> "SHOW CREATE MATERIALIZED VIEW";
            case IQueryModel.SHOW_CREATE_LIVE_VIEW -> "SHOW CREATE LIVE VIEW";
            case IQueryModel.SHOW_CREATE_DATABASE -> "SHOW CREATE DATABASE";
            default -> null;
        };
    }

    private static boolean hasLinearFill(ObjList<ExpressionNode> fill) {
        for (int i = 0, n = fill.size(); i < n; i++) {
            if (isLinearKeyword(fill.getQuick(i).token)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasLiteralRef(ExpressionNode node, CharSequence name, int dot) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL) {
            return Chars.equalsIgnoreCase(node.token, name)
                    || (dot > -1 && Chars.equalsIgnoreCase(node.token, name, dot + 1, name.length()));
        }
        if (node.paramCount < 3) {
            return hasLiteralRef(node.lhs, name, dot) || hasLiteralRef(node.rhs, name, dot);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasLiteralRef(node.args.getQuick(i), name, dot)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when {@code model} hands its base's rows on in the order it received them, so an ordering
     * restated below it is still the order its parent sees. A projection does; anything that
     * aggregates, de-duplicates, joins or windows decides the order itself.
     */
    private static boolean isRowOrderPreserving(IQueryModel model) {
        if (model.getJoinModels().size() > 1) {
            return false;
        }
        return switch (model.getSelectModelType()) {
            case IQueryModel.SELECT_MODEL_NONE,
                 IQueryModel.SELECT_MODEL_CHOOSE,
                 IQueryModel.SELECT_MODEL_VIRTUAL -> true;
            default -> false;
        };
    }

    private static boolean hasNestedUnionAll(IQueryModel model) {
        for (IQueryModel u = model.getNestedModel(); u != null; u = u.getNestedModel()) {
            if (u.getUnionModel() != null && u.getSetOperationType() == IQueryModel.SET_OPERATION_UNION_ALL) {
                return true;
            }
        }
        return false;
    }

    // Whether a FILL list holds a value other than NONE, which fills the empty buckets of a SAMPLE BY with rows.
    private static boolean hasNonNoneFill(@Nullable ObjList<ExpressionNode> fill) {
        if (fill == null) {
            return false;
        }
        for (int i = 0, n = fill.size(); i < n; i++) {
            if (!isNoneKeyword(fill.getQuick(i).token)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns true when rewriteSampleBy moved a non-NONE FILL list onto
     * baseModel.fillValues. Callers use this to detect SAMPLE BY FILL in the
     * rewritten-by-rewriteSampleBy form, where groupByModel.sampleByFill is
     * still empty because moveSampleByFrom has not run.
     */
    private static boolean hasNonNoneRewrittenFill(IQueryModel baseModel) {
        return baseModel.getFillStride() != null && hasNonNoneFill(baseModel.getFillValues());
    }

    // Returns true when every leaf in the expression tree is a literal constant
    // (no function calls, bind variables, or column references). Used to decide
    // whether a constWhereClause can be evaluated at compile time by the code
    // generator (e.g. folded to EmptyTableRecordCursorFactory when false).
    private static boolean isCompileTimeConstant(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        return switch (node.type) {
            case ExpressionNode.CONSTANT -> true;
            case ExpressionNode.OPERATION -> isCompileTimeConstant(node.lhs) && isCompileTimeConstant(node.rhs);
            default -> false;
        };
    }

    private static boolean hasTimeSeriesJoin(IQueryModel model) {
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            switch (joinModels.getQuick(i).getJoinType()) {
                case IQueryModel.JOIN_ASOF:
                case IQueryModel.JOIN_LT:
                case IQueryModel.JOIN_SPLICE:
                case IQueryModel.JOIN_WINDOW:
                case IQueryModel.JOIN_HORIZON:
                    return true;
            }
        }
        return false;
    }

    /**
     * Returns true for join types that NULL-extend the master (left) side: SPLICE, FULL OUTER and
     * RIGHT OUTER, plus the JOIN_CROSS_RIGHT / JOIN_CROSS_FULL variants {@code homogenizeCrossJoins}
     * produces for a non-equi RIGHT/FULL OUTER ON clause. Each emits rows with all master columns
     * NULL, so a WHERE predicate on such a table must stay a post-join filter rather than push into
     * its sub-query: pushing it leaks NULL-master rows (e.g. {@code a RIGHT JOIN b WHERE a.k = 'v'}
     * keeps unmatched b rows whose a.k is NULL), and for SPLICE it also changes which master row
     * prevails. An inner-join ON conjunct gates the inner join, which runs first, so it still pushes
     * down. {@link #precomputeNullingJoinAnchors} turns this into the per-level anchor lookups.
     */
    private static boolean isMasterNullingJoinType(int joinType) {
        return joinType == IQueryModel.JOIN_SPLICE
                || joinType == IQueryModel.JOIN_FULL_OUTER
                || joinType == IQueryModel.JOIN_RIGHT_OUTER
                || joinType == IQueryModel.JOIN_CROSS_RIGHT
                || joinType == IQueryModel.JOIN_CROSS_FULL;
    }

    /**
     * Returns true for a join whose result depends on which master rows arrive NULL-extended: INNER
     * and CROSS drop or multiply them, RIGHT and FULL OUTER drop the unmatched ones. Such a join
     * cannot run before an earlier non-equi RIGHT/FULL OUTER join, see
     * {@code constrainJoinsAfterReorderedNullingJoins}. A CROSS join counts only when a later join
     * depends on it: doReorderTables otherwise appends it after the outer join already.
     */
    private static boolean isNullingJoinConsumer(IQueryModel model) {
        final int joinType = model.getJoinType();
        return joinType == IQueryModel.JOIN_INNER
                || joinType == IQueryModel.JOIN_RIGHT_OUTER
                || joinType == IQueryModel.JOIN_FULL_OUTER
                || (joinType == IQueryModel.JOIN_CROSS && model.getDependencies().size() > 0);
    }

    private static boolean isOrderedByDesignatedTimestamp(IQueryModel model) {
        return model.getTimestamp() != null
                && model.getOrderBy().size() == 1
                && Chars.equals(model.getOrderBy().getQuick(0).token, model.getTimestamp().token);
    }

    private static boolean isPivotInSubquery(IQueryModel model, ExpressionNode node) {
        final ObjList<PivotForColumn> columns = model.getPivotForColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).getSelectSubqueryExpr() == node) {
                return true;
            }
        }
        return false;
    }

    // Whether the model reads the table through the view it was expanded from. The view lends its authority
    // to the tables its definition names only, see SqlExecutionContext.TableFunctionView.isDependency(): a
    // table a caller substitutes into the view, e.g. through an OVERRIDABLE variable, is read as the caller.
    private static boolean isReadThroughView(
            IQueryModel model,
            TableToken tableToken,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode viewNameExpr = model.getViewNameExpr();
        return viewNameExpr != null && TableUtils.getTableFunctionView(viewNameExpr, executionContext).isDependency(tableToken);
    }

    /**
     * Reports whether every bound in a timestamp predicate is known at parse time, so that
     * analyzeAndOffset() can bake the calendar offset into the interval bounds. A bind variable or a
     * scalar sub-query resolves only at execution time and must stay a residual filter.
     * <p>
     * A cast is transparent here rather than dynamic: {@code ::} parses to a "cast" FUNCTION node, so
     * rejecting it outright would strand a static bound like {@code null::timestamp} in a filter. The
     * recursion below still walks the cast's operand, so {@code $1::timestamp} and a cast sub-query
     * stay rejected through their own arms.
     */
    private static boolean isStaticTimestampPredicate(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        if (node.type == CONSTANT) {
            return node.token == null || Chars.indexOf(node.token, '$') < 0;
        }
        if (node.type == LITERAL) {
            return true;
        }
        if (node.type != OPERATION
                && node.type != SET_OPERATION
                && (node.type != FUNCTION
                || !(isInKeyword(node.token)
                || isBetweenKeyword(node.token)
                || isCastKeyword(node.token)
                || Chars.equalsIgnoreCase(node.token, "and_offset")))) {
            return false;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!isStaticTimestampPredicate(node.args.getQuick(i))) {
                return false;
            }
        }
        return isStaticTimestampPredicate(node.lhs) && isStaticTimestampPredicate(node.rhs);
    }

    private static boolean isSymbolColumn(ExpressionNode countDistinctExpr, IQueryModel nested) {
        return countDistinctExpr.rhs.type == LITERAL
                && nested.getAliasToColumnMap().get(countDistinctExpr.rhs.token) != null
                && nested.getAliasToColumnMap().get(countDistinctExpr.rhs.token).getColumnType() == ColumnType.SYMBOL;
    }

    /**
     * Checks if the token is a time function that returns the current time.
     * These functions cannot be pushed through dateadd transformations because
     * their values are not constant relative to the timestamp column.
     * Uses SqlKeywords methods for efficient case-insensitive matching.
     */
    private static boolean isTimeFunctionKeyword(CharSequence token) {
        return isNowKeyword(token)
                || isSysdateKeyword(token)
                || isSystimestampKeyword(token)
                || isCurrentTimestampKeyword(token);
    }

    /**
     * Returns true when a WHERE predicate that reads only the table of a join model with this join
     * type may filter that table before the join, as far as the table's own join goes: every join
     * type outside {@link #joinBarriers}, and RIGHT OUTER, which preserves its right side. A row
     * that such a predicate rejects then yields no output row whether the predicate runs before or
     * after the join, as for the master of a LEFT join. A LEFT or FULL join NULL-extends its right
     * side, and an ASOF, SPLICE or other barrier join picks its right rows by its own rules, so a
     * predicate on that side stays after the join. An inner-join ON conjunct keeps its own routing.
     * The caller still keeps the predicate above a later join that NULL-extends the table; see
     * {@link #masterNullingJoinIndexInOrder}.
     */
    private static boolean isWherePushableBelowJoin(int joinType, ExpressionNode node) {
        return joinBarriers.excludes(joinType) || (joinType == IQueryModel.JOIN_RIGHT_OUTER && !node.innerPredicate);
    }

    private static void linkDependencies(IQueryModel model, int parent, int child) {
        model.getJoinModels().getQuick(parent).addDependency(child);
    }

    private static boolean matchesModelAlias(CharSequence prefix, IQueryModel model) {
        if (model.getAlias() != null && Chars.equalsIgnoreCase(model.getAlias().token, prefix)) {
            return true;
        }
        return model.getTableName() != null && Chars.equalsIgnoreCase(model.getTableName(), prefix);
    }

    private static boolean modelIsFlex(IQueryModel model) {
        return model != null && flexColumnModelTypes.contains(model.getSelectModelType());
    }

    // Hands an object the propagation in kept-whole mode fills or takes from its pools to the listener tests set, see
    // setKeptWholePoolListenerForTesting().
    private static <T> T notifyKeptWholePoolListener(T object) {
        final Consumer<Object> listener = keptWholePoolListener;
        if (listener != null) {
            listener.accept(object);
        }
        return object;
    }

    /**
     * Parses a unit character from a dateadd unit token.
     * Handles both quoted ('h') and unquoted (h) formats.
     *
     * @param unitToken the unit token from the expression
     * @return the unit character, or 0 if parsing fails
     */
    private static char parseUnitCharacter(CharSequence unitToken) {
        if (unitToken == null || unitToken.isEmpty()) {
            return 0;
        }
        int len = unitToken.length();
        if (len == 3 && unitToken.charAt(0) == '\'' && unitToken.charAt(2) == '\'') {
            // Quoted single char: 'h'
            return unitToken.charAt(1);
        } else if (len == 1) {
            // Unquoted single char: h
            return unitToken.charAt(0);
        }
        // Invalid format
        return 0;
    }

    static boolean printRecordColumnOrNull(Record record, RecordMetadata metadata, StringSink sink, int position) throws SqlException {
        final int columnType = metadata.getColumnType(0);
        sink.clear();
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.STRING:
            case ColumnType.ARRAY_STRING: {
                final CharSequence val = record.getStrA(0);
                if (val == null) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.SYMBOL: {
                final CharSequence val = record.getSymA(0);
                if (val == null) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.VARCHAR: {
                final var val = record.getVarcharA(0);
                if (val == null) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.INT: {
                final int val = record.getInt(0);
                if (val == Numbers.INT_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.LONG: {
                final long val = record.getLong(0);
                if (val == Numbers.LONG_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.SHORT: {
                // short and byte doesn't have null
                final short val = record.getShort(0);
                sink.put(val);
                return false;
            }
            case ColumnType.BYTE: {
                final byte val = record.getByte(0);
                sink.put(val);
                return false;
            }
            case ColumnType.DOUBLE: {
                final double val = record.getDouble(0);
                if (!Numbers.isFinite(val)) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.FLOAT: {
                final float val = record.getFloat(0);
                if (!Numbers.isFinite(val)) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.DATE: {
                final long val = record.getDate(0);
                if (val == Numbers.LONG_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.putISODateMillis(val);
                return false;
            }
            case ColumnType.TIMESTAMP: {
                final long val = record.getTimestamp(0);
                if (val == Numbers.LONG_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.putISODate(ColumnType.getTimestampDriver(columnType), val);
                return false;
            }
            case ColumnType.CHAR: {
                final char val = record.getChar(0);
                if (val == 0) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.BOOLEAN: {
                sink.put(record.getBool(0));
                return false;
            }
            case ColumnType.NULL: {
                sink.put("NULL");
                return true;
            }
            case ColumnType.GEOBYTE: {
                final byte val = record.getGeoByte(0);
                if (val == GeoHashes.BYTE_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.GEOSHORT: {
                final short val = record.getGeoShort(0);
                if (val == GeoHashes.SHORT_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.GEOINT: {
                final int val = record.getGeoInt(0);
                if (val == GeoHashes.INT_NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.GEOLONG: {
                final long val = record.getGeoLong(0);
                if (val == GeoHashes.NULL) {
                    sink.put("NULL");
                    return true;
                }
                sink.put(val);
                return false;
            }
            case ColumnType.LONG128:
                // fall through
            case ColumnType.UUID: {
                final long hi = record.getLong128Hi(0);
                final long lo = record.getLong128Lo(0);
                if (Uuid.isNull(lo, hi)) {
                    sink.put("NULL");
                    return true;
                }
                Uuid uuid = new Uuid(lo, hi);
                uuid.toSink(sink);
                return false;
            }
            case ColumnType.IPv4: {
                final int val = record.getIPv4(0);
                if (val == IPv4_NULL) {
                    sink.put("NULL");
                    return true;
                }
                Numbers.intToIPv4Sink(sink, val);
                return false;
            }
            case ColumnType.DECIMAL8: {
                final byte val = record.getDecimal8(0);
                if (val == Decimals.DECIMAL8_NULL) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(val, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            case ColumnType.DECIMAL16: {
                final short val = record.getDecimal16(0);
                if (val == Decimals.DECIMAL16_NULL) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(val, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            case ColumnType.DECIMAL32: {
                final int val = record.getDecimal32(0);
                if (val == Decimals.DECIMAL32_NULL) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(val, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            case ColumnType.DECIMAL64: {
                final long val = record.getDecimal64(0);
                if (val == Decimals.DECIMAL64_NULL) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(val, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            case ColumnType.DECIMAL128: {
                final var decimal = Misc.getThreadLocalDecimal128();
                record.getDecimal128(0, decimal);
                if (decimal.isNull()) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(decimal, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            case ColumnType.DECIMAL256: {
                final var decimal = Misc.getThreadLocalDecimal256();
                record.getDecimal256(0, decimal);
                if (decimal.isNull()) {
                    sink.put("NULL");
                    return true;
                }
                Decimals.append(decimal, ColumnType.getDecimalPrecision(columnType), ColumnType.getDecimalScale(columnType), sink);
                return false;
            }
            default:
                throw SqlException.$(position, "unsupported PIVOT FOR column type: ").put(ColumnType.nameOf(columnType));
        }
    }

    private static void pushDownLimitAdvice(IQueryModel model, IQueryModel nestedModel, boolean rowCountChanges) {
        if ((nestedModel.getOrderBy().size() == 0 || isOrderedByDesignatedTimestamp(nestedModel)) && !rowCountChanges) {
            nestedModel.setLimitAdvice(model.getLimitLo(), model.getLimitHi());
        }
    }

    // The order optimiseOrderBy() requires of a model, given the order its parent requires of it.
    private static int requiredOrderByMnemonic(IQueryModel model, int topLevelOrderByMnemonic) {
        // limit x,y forces order materialization; we can't push order by past it and need to discover actual nested ordering
        if (model.getLimitLo() != null) {
            topLevelOrderByMnemonic = OrderByMnemonic.ORDER_BY_UNKNOWN;
        }

        // if model has explicit timestamp then we should detect and preserve actual order because it might be used for asof/lt/splice join
        if (model.getTimestamp() != null) {
            topLevelOrderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
        }

        // keep order by on model with window functions to speed up query (especially when it matches window order by)
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW && model.getOrderBy().size() > 0) {
            topLevelOrderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
        }
        return topLevelOrderByMnemonic;
    }

    // Returns the column a grouping set key names: the column behind a SELECT alias, as in
    // "a x ... GROUPING SETS ((x))", or the key itself. Returns null for the alias of an
    // expression, which names no column.
    private static @Nullable CharSequence resolveGroupingSetKeyColumn(IQueryModel selectModel, CharSequence key) {
        final QueryColumn column = selectModel.getAliasToColumnMap().get(key);
        if (column == null) {
            return key;
        }
        return column.getAst().type == LITERAL ? column.getAst().token : null;
    }

    // The bytes a scan reads for each row of a column of the type, see addRowColumnIfNoTopDownColumns(). A value of a
    // type whose values vary in size can take any number of bytes, so such a type costs at least 2^30, more than any set
    // of columns of a fixed size, and the types rank by what a value of each typically costs: a VARCHAR keeps a short
    // value in its index entry, a STRING takes two bytes for each character, a BINARY value can be a blob of any size,
    // and an array value holds any number of elements, which a parquet partition decodes one by one. An array costs
    // Integer.MAX_VALUE, as a type the optimiser has not resolved does.
    private static int scannedBytesPerRow(int columnType) {
        if (columnType < 0) {
            return Integer.MAX_VALUE;
        }
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> 1 << 30;
            case ColumnType.STRING -> (1 << 30) + (1 << 28);
            case ColumnType.BINARY -> (1 << 30) + (1 << 29);
            default -> {
                final int bytes = ColumnType.isVarSize(columnType) ? 0 : ColumnType.sizeOf(columnType);
                yield bytes > 0 ? bytes : Integer.MAX_VALUE;
            }
        };
    }

    /**
     * Recurse down expression node tree looking for an alias.
     */
    private static boolean searchExpressionNodeForAlias(ExpressionNode node, CharSequence alias, ArrayDeque<ExpressionNode> sqlNodeStack) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (Chars.equalsIgnoreCase(node.token, alias)) {
                    return true;
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.add(node.args.getQuick(i));
                }
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return false;
    }

    private static boolean shouldPropagateFillOffset(
            ExpressionNode sampleByTimezoneName,
            boolean hasSubDayTimezoneWrap,
            ExpressionNode sampleByFrom,
            boolean hasFillFastPathTz,
            ExpressionNode sampleByOffset
    ) {
        return (sampleByTimezoneName == null
                || (hasSubDayTimezoneWrap && sampleByFrom != null)
                || hasFillFastPathTz)
                && sampleByOffset != null
                && sampleByOffset != SqlParser.ZERO_OFFSET;
    }

    // If every window column shares one identical OVER (ORDER BY <col> <dir>), returns the first such
    // window column (the caller reads the order column and direction from it); otherwise null.
    private static WindowExpression uniformWindowOrderColumn(IQueryModel model) {
        WindowExpression first = null;
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                final WindowExpression ac = (WindowExpression) qc;
                if (ac.getOrderBy().size() != 1) {
                    return null;
                }
                if (first == null) {
                    first = ac;
                } else if (!Chars.equalsIgnoreCase(ac.getOrderBy().getQuick(0).token, first.getOrderBy().getQuick(0).token)
                        || ac.getOrderByDirection().getQuick(0) != first.getOrderByDirection().getQuick(0)) {
                    return null;
                }
            }
        }
        return first;
    }

    private static void unlinkDependencies(IQueryModel model, int parent, int child) {
        model.getJoinModels().getQuick(parent).removeDependency(child);
    }

    private static int wildcardPosition(ExpressionNode ast) {
        int position = ast.position;
        int dot = Chars.indexOfLastUnquoted(ast.token, '.');
        if (dot > -1) {
            position += dot + 1;
        }
        return position;
    }

    private void addColumnToSelectModel(IQueryModel model, IntList insertColumnIndexes, ObjList<QueryColumn> insertColumnAliases, CharSequence timestampAlias) {
        tempColumns2.clear();
        tempColumns2.addAll(model.getBottomUpColumns());
        model.clearColumnMapStructs();

        // These are merged columns; the assumption is that the insetColumnIndexes are ordered.
        // This loop will fail miserably in indexes are unordered.
        int src1ColumnCount = tempColumns2.size();
        int src2ColumnCount = insertColumnIndexes.size();
        for (int i = 0, k = 0, m = 0; i < src1ColumnCount || k < src2ColumnCount; m++) {
            if (k < src2ColumnCount && insertColumnIndexes.getQuick(k) == m) {
                QueryColumn column = insertColumnAliases.get(k);
                // insert column at this position, this column must reference our timestamp, that
                // comes out of the group-by result set, but with user-provided aliases.
                if (column.getAst().type == LITERAL) {
                    model.addBottomUpColumnIfNotExists(nextColumn(column.getAlias(), timestampAlias, column.isIncludeIntoWildcard()));
                } else {
                    model.addBottomUpColumnIfNotExists(column);
                }
                k++;
            } else {
                QueryColumn qcFrom = tempColumns2.getQuick(i);
                model.addBottomUpColumnIfNotExists(nextColumn(qcFrom.getAlias()));
                i++;
            }
        }
    }

    /*
     * Uses validating model to determine if column name exists and non-ambiguous in case of using joins.
     */
    private void addColumnToTranslatingModel(
            QueryColumn column,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        if (baseModel != null) {
            final CharSequence refColumn = column.getAst().token;
            final int dot = Chars.indexOfLastUnquoted(refColumn, '.');
            validateColumnAndGetModelIndex(
                    baseModel,
                    innerVirtualModel,
                    refColumn,
                    dot,
                    column.getAst().position,
                    false
            );
            // when we have only one model, e.g. this is not a join,
            // and there is a table alias to lookup column;
            // we will remove this alias as unneeded
            if (dot != -1 && baseModel.getJoinModels().size() == 1) {
                ExpressionNode base = column.getAst();
                column.of(
                        column.getAlias(),
                        expressionNodePool.next().of(
                                base.type,
                                base.token.subSequence(dot + 1, base.token.length()),
                                base.precedence,
                                base.position
                        ),
                        column.isIncludeIntoWildcard()
                );
            }
        }
        translatingModel.addBottomUpColumn(column);
    }

    // Gives a model that projects, selects no column as is and has no top-down columns the one column its rows need,
    // see addRowColumnIfNoTopDownColumns(): the column it computes from the fewest bytes of each row of its source, the
    // first of them when several read as few. An aggregate whose state grows with the values it reads, such as
    // count_distinct(), costs more for each row than reading a wider column does, so it comes after every column that
    // keeps a state of a fixed size, see hasFixedSizeState(). Every read computes the keys of a model that groups, see
    // retainGroupByKeysAsTopDownColumns(), so the source reads what the keys read whichever column the model keeps, and
    // a key adds nothing to it. A column, or the keys, computed from no column of a source that projects leaves that
    // source every column, more than any column that names some of them reads, and of a table, which gives its rows
    // with no column, none.
    private void addComputedRowColumn(IQueryModel model, @Nullable IQueryModel source) {
        final boolean isRowFree = source == null || (source.getNestedModel() == null && source.getTableNameExpr() != null);
        // above what any set of columns of the source reads, see addScannedBytes()
        final long everyColumnBytes = Integer.MAX_VALUE + 1L;
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        long keyBytes = -1;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            if (isGroupingKey(model, column)) {
                keyBytes = addScannedBytes(keyBytes, scannedBytesPerRowOfColumn(column, source));
            }
        }
        QueryColumn rowColumn = null;
        long rowColumnBytes = Long.MAX_VALUE;
        boolean isRowColumnFixedSize = false;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            long bytes = isGroupingKey(model, column)
                    ? keyBytes
                    : addScannedBytes(keyBytes, scannedBytesPerRowOfColumn(column, source));
            if (bytes < 0) {
                bytes = isRowFree ? 0 : everyColumnBytes;
            }
            final boolean isFixedSize = hasFixedSizeState(column);
            if (rowColumn == null
                    || (isFixedSize && !isRowColumnFixedSize)
                    || (isFixedSize == isRowColumnFixedSize && bytes < rowColumnBytes)) {
                rowColumn = column;
                rowColumnBytes = bytes;
                isRowColumnFixedSize = isFixedSize;
            }
        }
        if (rowColumn != null) {
            addTopDownColumn(rowColumn.getAlias(), model);
        }
    }

    private QueryColumn addCursorFunctionAsCrossJoin(
            ExpressionNode node,
            @Nullable CharSequence alias,
            IQueryModel cursorModel,
            @Nullable IQueryModel innerVirtualModel,
            IQueryModel translatingModel,
            IQueryModel baseModel,
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        QueryColumn qc = cursorModel.findBottomUpColumnByAst(node);
        if (qc == null) {
            // we are about to add a new column as a join model to the base model
            // the name of this column must not clash with any name of the base mode
            CharSequence baseAlias;
            if (alias != null) {
                baseAlias = createColumnAlias(alias, baseModel);
            } else {
                baseAlias = createColumnAlias(node, baseModel);
            }

            // add to temp aliases so that two cursors cannot use the same alias!
            baseAlias = SqlUtil.createColumnAlias(characterStore, baseAlias, -1, tempCursorAliases, tempCursorAliasSequenceMap, false);

            final QueryColumn crossColumn = queryColumnPool.next().of(baseAlias, node);

            final IQueryModel cross = queryModelPool.next();
            cross.setJoinType(IQueryModel.JOIN_CROSS);
            cross.setSelectModelType(IQueryModel.SELECT_MODEL_CURSOR);
            cross.setAlias(makeJoinAlias());

            final IQueryModel crossInner = queryModelPool.next();
            crossInner.setTableNameExpr(node);
            // A cursor function in a view's select list reads its table through the view, like one in the
            // view's FROM clause. addJoinModel() below propagates the view only after the function is parsed.
            crossInner.setViewNameExpr(baseModel.getViewNameExpr());
            parseFunctionAndEnumerateColumns(crossInner, sqlExecutionContext, sqlParserCallback);
            cross.setNestedModel(crossInner);

            cross.addBottomUpColumn(crossColumn);
            baseModel.addJoinModel(cross);

            // keep track of duplicates
            tempCursorAliases.put(baseAlias, crossColumn);

            // now we need to make alias in the translating column

            CharSequence translatingAlias;
            translatingAlias = createColumnAlias(baseAlias, translatingModel);

            // add trackable expression to a cursor model
            cursorModel.addBottomUpColumn(queryColumnPool.next().of(baseAlias, node));

            qc = queryColumnPool.next().of(translatingAlias, nextLiteral(baseAlias));
            translatingModel.addBottomUpColumn(qc);

        } else {
            final CharSequence al = translatingModel.getColumnNameToAliasMap().get(qc.getAlias());
            if (alias != null && !Chars.equalsIgnoreCase(al, alias)) {
                QueryColumn existing = translatingModel.getAliasToColumnMap().get(alias);
                if (existing == null) {
                    // create new column
                    qc = nextColumn(alias, al);
                    translatingModel.addBottomUpColumn(qc);

                    if (innerVirtualModel != null) {
                        innerVirtualModel.addBottomUpColumn(qc);
                    }

                    return qc;
                }

                if (compareNodesExact(node, existing.getAst())) {
                    return existing;
                }

                throw SqlException.invalidColumn(node.position, "duplicate alias");
            }

            // check if column is in an inner virtual model as requested
            qc = translatingModel.getAliasToColumnMap().get(al);
        }
        if (innerVirtualModel != null) {
            innerVirtualModel.addBottomUpColumn(qc);
        }
        return qc;
    }

    private void addFilterOrEmitJoin(IQueryModel parent, int idx, int ai, CharSequence an, ExpressionNode ao, int bi, CharSequence bn, ExpressionNode bo) {
        if (ai == bi && Chars.equals(an, bn)) {
            deletedContexts.add(idx);
            return;
        }

        if (ai == bi) {
            // (same table)
            OperatorExpression eqOp = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("=");
            ExpressionNode node = expressionNodePool.next().of(OPERATION, eqOp.operator.token, eqOp.precedence, 0);
            node.paramCount = 2;
            node.lhs = ao;
            node.rhs = bo;
            addWhereNode(parent, ai, node);
        } else {
            // (different tables)
            JoinContext jc = contextPool.next();
            jc.aIndexes.add(ai);
            jc.aNames.add(an);
            jc.aNodes.add(ao);
            jc.bIndexes.add(bi);
            jc.bNames.add(bn);
            jc.bNodes.add(bo);
            jc.slaveIndex = Math.max(ai, bi);
            jc.parents.add(Math.min(ai, bi));
            emittedJoinClauses.add(jc);
        }

        deletedContexts.add(idx);
    }

    private void addFunction(
            QueryColumn qc,
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel windowModel,
            IQueryModel groupByModel,
            IQueryModel outerVirtualModel,
            IQueryModel distinctModel
    ) throws SqlException {
        // Adds what intended to be a function (rather than a literal) to the
        // inner virtual model. It is possible that the function will have
        // the same alias as the existing table columns. We will "temporarily"
        // rename the function alias, so it does not clash. And after that,
        // the "innerColumn" will restore the alias specified by the user. This
        // alias comes on the `qc.getAlias()`.

        QueryColumn virtualColumn = ensureAliasUniqueness(innerVirtualModel, qc);
        innerVirtualModel.addBottomUpColumn(virtualColumn);

        // we also create a column that references this inner layer from outer layer,
        // for example when we have:
        // select a, b+c ...
        // it should translate to:
        // select a, x from (select a, b+c x from (select a,b,c ...))
        // Both references keep the wildcard visibility of qc: an ORDER BY expression
        // that the select list does not output must stay out of SELECT * above them.
        final QueryColumn innerColumn = nextColumn(qc.getAlias(), virtualColumn.getAlias(), qc.isIncludeIntoWildcard());
        // outer column's should use innerColumn alias
        final QueryColumn outerColumn = nextColumn(qc.getAlias(), innerColumn.getAlias(), qc.isIncludeIntoWildcard());

        // pull literals only into a translating model
        emitLiterals(qc.getAst(), translatingModel, innerVirtualModel, baseModel, false, false, false);
        groupByModel.addBottomUpColumn(innerColumn);
        windowModel.addBottomUpColumn(innerColumn);
        outerVirtualModel.addBottomUpColumn(outerColumn);
        distinctModel.addBottomUpColumn(innerColumn);
    }

    private void addJoinContext(IQueryModel parent, JoinContext context) {
        IQueryModel jm = parent.getJoinModels().getQuick(context.slaveIndex);
        JoinContext other = jm.getJoinContext();
        if (other == null || other.slaveIndex == -1) {
            jm.setContext(context);
        } else {
            jm.setContext(mergeContexts(parent, other, context));
        }
    }

    // Lower-indexed inner window models can't resolve the literal from their
    // nested chain, and the referencing site itself already exposes it, so only
    // models strictly above the literal's origin and below upToExclusive get it.
    private void addLiteralPassThroughToInnerWindowModels(
            ExpressionNode node,
            ObjList<IQueryModel> innerWindowModels,
            int upToExclusive
    ) throws SqlException {
        if (node == null) {
            return;
        }
        sqlNodeStack.clear();
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.type == LITERAL) {
                    int ownerIdx = findInnerWindowModelOwnerIdx(innerWindowModels, node.token);
                    for (int i = ownerIdx + 1; i < upToExclusive; i++) {
                        IQueryModel innerWm = innerWindowModels.getQuick(i);
                        if (innerWm.getAliasToColumnMap().excludes(node.token)) {
                            innerWm.addBottomUpColumn(nextColumn(node.token));
                        }
                    }
                }
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        sqlNodeStack.push(node.rhs);
                    }
                    node = node.lhs;
                } else {
                    for (int i = 0, k = node.paramCount; i < k; i++) {
                        ExpressionNode arg = node.args.getQuick(i);
                        if (arg != null) {
                            sqlNodeStack.push(arg);
                        }
                    }
                    node = null;
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    // add table prefix to all column references to make it easier to compare expressions
    private void addMissingTablePrefixesForGroupByQueries(ExpressionNode node, IQueryModel baseModel, IQueryModel innerVirtualModel) throws SqlException {
        sqlNodeStack.clear();

        ExpressionNode temp = addMissingTablePrefixesForGroupByQueries0(node, baseModel, innerVirtualModel);
        if (temp != node) {
            node.of(LITERAL, temp.token, node.precedence, node.position);
            return;
        }

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        temp = addMissingTablePrefixesForGroupByQueries0(node.rhs, baseModel, innerVirtualModel);
                        if (node.rhs == temp) {
                            sqlNodeStack.push(node.rhs);
                        } else {
                            node.rhs = temp;
                        }
                    }

                    if (node.lhs != null) {
                        temp = addMissingTablePrefixesForGroupByQueries0(node.lhs, baseModel, innerVirtualModel);
                        if (temp == node.lhs) {
                            node = node.lhs;
                        } else {
                            node.lhs = temp;
                            node = null;
                        }
                    } else {
                        node = null;
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        temp = addMissingTablePrefixesForGroupByQueries0(e, baseModel, innerVirtualModel);
                        if (e == temp) {
                            sqlNodeStack.push(e);
                        } else {
                            node.args.setQuick(i, temp);
                        }
                    }

                    ExpressionNode e = node.args.getQuick(0);
                    temp = addMissingTablePrefixesForGroupByQueries0(e, baseModel, innerVirtualModel);
                    if (e == temp) {
                        node = e;
                    } else {
                        node.args.setQuick(0, temp);
                        node = null;
                    }
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private ExpressionNode addMissingTablePrefixesForGroupByQueries0(
            ExpressionNode node,
            IQueryModel baseModel,
            IQueryModel innerVirtualModel
    ) throws SqlException {
        if (node != null && node.type == LITERAL) {
            CharSequence col = node.token;
            final int dot = Chars.indexOfLastUnquoted(col, '.');
            int modelIndex = validateColumnAndGetModelIndex(baseModel, innerVirtualModel, col, dot, node.position, true);
            boolean addAlias = dot == -1 && baseModel.getJoinModels().size() > 1;
            boolean removeAlias = dot > -1 && baseModel.getJoinModels().size() == 1;

            if (addAlias || removeAlias) {
                CharacterStoreEntry entry = characterStore.newEntry();
                if (addAlias) {
                    CharSequence alias = baseModel.getModelAliasIndexes().keys().get(modelIndex);
                    entry.put(alias).put('.').put(col);
                } else {
                    entry.put(col, dot + 1, col.length());
                }
                CharSequence prefixedCol = entry.toImmutable();
                return expressionNodePool.next().of(LITERAL, prefixedCol, node.precedence, node.position);
            }
        }
        return node;
    }

    private void addModelOnPredicate(ExpressionNode node, int sourceIndex, int joinIndex) {
        assert joinIndex >= 0;
        tempExprs.add(node);
        tempIntList.add(sourceIndex);
        tempIntList.add(joinIndex);
    }

    private void addModelOnPredicateFromCollectedIndexes(ExpressionNode node, int joinIndex) {
        int sourceIndex = -1;
        final int aSize = literalCollectorAIndexes.size();
        if (aSize == 1) {
            sourceIndex = literalCollectorAIndexes.get(0);
        } else if (aSize > 1) {
            return;
        }

        final int bSize = literalCollectorBIndexes.size();
        if (bSize == 1) {
            final int bIndex = literalCollectorBIndexes.get(0);
            if (sourceIndex > -1 && sourceIndex != bIndex) {
                return;
            }
            sourceIndex = bIndex;
        } else if (bSize > 1) {
            return;
        }

        if (sourceIndex > -1) {
            addModelOnPredicate(node, sourceIndex, joinIndex);
        }
    }

    private void addModelOnPredicateIfSingleModel(IQueryModel parent, ExpressionNode node, int joinIndex) throws SqlException {
        tempIntHashSet.clear();
        literalCollector.withModel(parent);
        literalCollector.resetCounts();
        traversalAlgo.traverse(node, literalCollector.to(tempIntHashSet));
        if (tempIntHashSet.size() == 1) {
            addModelOnPredicate(node, tempIntHashSet.get(0), joinIndex);
        }
    }

    private void addOrderingConstraint(IQueryModel parent, int parentIndex, int childIndex) {
        assert parentIndex < childIndex;
        final IQueryModel childModel = parent.getJoinModels().getQuick(childIndex);
        JoinContext childContext = childModel.getJoinContext();
        if (childContext == null) {
            childModel.setContext(childContext = contextPool.next());
            childContext.slaveIndex = childIndex;
        }
        childContext.parents.add(parentIndex);
        linkDependencies(parent, parentIndex, childIndex);
    }

    private void addOuterJoinExpression(IQueryModel parent, IQueryModel model, int joinIndex, ExpressionNode node) {
        model.setOuterJoinExpressionClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, model.getOuterJoinExpressionClause(), node));
        // add dependency to prevent previous model reordering (left/right outer joins are not symmetric)
        if (joinIndex > 0) {
            linkDependencies(parent, joinIndex - 1, joinIndex);
        }
    }

    private void addPivotAggregatesToInnerModel(IQueryModel model, IQueryModel innerModel) throws SqlException {
        for (int i = 0, n = model.getPivotGroupByColumns().size(); i < n; i++) {
            QueryColumn qc = model.getPivotGroupByColumns().getQuick(i);
            innerModel.addBottomUpColumn(qc);
        }
    }

    private void addPivotColumnsToOuterModel(int totalCombinations, IQueryModel model, IQueryModel outerModel) throws SqlException {
        ObjList<PivotForColumn> pivotForColumns = model.getPivotForColumns();
        ObjList<QueryColumn> pivotAggregates = model.getPivotGroupByColumns();
        int forColumnCount = pivotForColumns.size();
        int aggregateCount = pivotAggregates.size();

        // Precompute the clean (quote-stripped) display names once. toColumnName re-scans the alias
        // and allocates a String on each call, and the combination loop below would otherwise repeat
        // that per combination: an aggregate alias is invariant across combinations, and a value alias
        // recurs across the combinations of a multi-FOR pivot. Cleaning them up front drops the
        // toColumnName calls from O(totalCombinations * (forColumnCount + aggregateCount)) to
        // O(sum(valueCounts) + aggregateCount). A quote-protected component ("in", "FNCL 2.5") cannot
        // be stripped once embedded mid-composite, so each is cleaned before concatenation;
        // protectColumnAlias below re-protects the assembled name as a whole when it still needs it.
        ObjList<CharSequence> cleanAggAliases = new ObjList<>(aggregateCount);
        for (int k = 0; k < aggregateCount; k++) {
            cleanAggAliases.add(SqlUtil.toColumnName(pivotAggregates.getQuick(k).getAlias()));
        }
        ObjList<ObjList<CharSequence>> cleanValueAliases = new ObjList<>(forColumnCount);
        for (int i = 0; i < forColumnCount; i++) {
            ObjList<CharSequence> valueAliases = pivotForColumns.getQuick(i).getValueAliases();
            ObjList<CharSequence> cleaned = new ObjList<>(valueAliases.size());
            for (int v = 0, vn = valueAliases.size(); v < vn; v++) {
                cleaned.add(SqlUtil.toColumnName(valueAliases.getQuick(v)));
            }
            cleanValueAliases.add(cleaned);
        }

        IntList indices = tempCrosses;
        indices.clear();
        for (int i = 0; i < forColumnCount; i++) {
            indices.add(0);
        }

        for (int combo = 0; combo < totalCombinations; combo++) {
            for (int k = 0; k < aggregateCount; k++) {
                QueryColumn aggColumn = pivotAggregates.getQuick(k);
                CharSequence aggAlias = aggColumn.getAlias();
                int position = aggColumn.getAst().position;
                ExpressionNode conditionNode = null;
                CharacterStoreEntry cse = characterStore.newEntry();

                for (int i = 0; i < forColumnCount; i++) {
                    PivotForColumn pivotForColumn = pivotForColumns.getQuick(i);
                    ObjList<ExpressionNode> valueList = pivotForColumn.getValueList();
                    int valueIndex = indices.getQuick(i);
                    ExpressionNode valueExpr = valueList.getQuick(valueIndex);
                    ExpressionNode colCondition = expressionNodePool.next().of(OPERATION, "=", 0, position);
                    colCondition.paramCount = 2;
                    colCondition.lhs = expressionNodePool.next().of(LITERAL, pivotForColumn.getInExprAlias(), 0, position);
                    colCondition.rhs = valueExpr;

                    if (conditionNode == null) {
                        conditionNode = colCondition;
                    } else {
                        ExpressionNode andNode = expressionNodePool.next().of(OPERATION, "and", 0, position);
                        andNode.paramCount = 2;
                        andNode.lhs = conditionNode;
                        andNode.rhs = colCondition;
                        conditionNode = andNode;
                    }

                    if (i > 0) {
                        cse.put('_');
                    }
                    cse.put(cleanValueAliases.getQuick(i).getQuick(valueIndex));
                }

                if (!model.isPivotGroupByColumnHasNoAlias()) {
                    cse.put('_').put(cleanAggAliases.getQuick(k));
                }

                // Use switch when: single FOR column, single constant value (not ELSE mode)
                ExpressionNode thenNode = expressionNodePool.next().of(LITERAL, aggAlias, 0, position);
                boolean isZeroOnEmpty = isZeroOnEmptyAggregate(aggColumn.getAst());
                ExpressionNode defaultNode;
                if (isZeroOnEmpty) {
                    defaultNode = expressionNodePool.next().of(CONSTANT, "0", 0, position);
                } else {
                    defaultNode = expressionNodePool.next().of(CONSTANT, "null", 0, position);
                }

                ExpressionNode caseNode;
                PivotForColumn firstForColumn = pivotForColumns.getQuick(0);
                int firstValueIndex = indices.getQuick(0);

                if (forColumnCount == 1) { // use switch function
                    caseNode = expressionNodePool.next().of(FUNCTION, "switch", 0, position);
                    caseNode.paramCount = 4;
                    caseNode.args.add(defaultNode);
                    caseNode.args.add(thenNode);
                    caseNode.args.add(firstForColumn.getValueList().getQuick(firstValueIndex));
                    caseNode.args.add(expressionNodePool.next().of(LITERAL, firstForColumn.getInExprAlias(), 0, position));
                } else {
                    caseNode = expressionNodePool.next().of(FUNCTION, "case", 0, position);
                    caseNode.paramCount = 3;
                    caseNode.args.add(defaultNode);
                    caseNode.args.add(thenNode);
                    caseNode.args.add(conditionNode);
                }

                ExpressionNode aggNode = expressionNodePool.next().of(
                        FUNCTION,
                        isZeroOnEmpty ? "sum" : "first_not_null",
                        0,
                        position
                );
                aggNode.paramCount = 1;
                aggNode.rhs = caseNode;

                // Re-protect the assembled composite as a whole: a dotted content (FNCL 2.5_s) would
                // otherwise be mis-split by later table.column resolution, and an operator-token content
                // (in) would collide - matching how a single-value pivot column is protected.
                CharSequence colName = SqlUtil.protectColumnAlias(characterStore, cse.toImmutable());
                outerModel.addBottomUpColumn(queryColumnPool.next().of(colName, aggNode));
            }

            for (int i = forColumnCount - 1; i >= 0; i--) {
                PivotForColumn pivotForColumn = pivotForColumns.getQuick(i);
                int newIndex = indices.getQuick(i) + 1;
                if (newIndex < pivotForColumn.getValueList().size()) {
                    indices.setQuick(i, newIndex);
                    break;
                }
                indices.setQuick(i, 0);
            }
        }
    }

    // Adds a value a PIVOT IN sub-query returned, as the token a plan of the value uses, to the values of its
    // FOR column.
    private void addPivotInValue(PivotForColumn pivotForColumn, CharSequence token, int position) {
        final CharSequence alias = SqlUtil.createExprColumnAlias(
                characterStore,
                unquote(token),
                pivotAliasMap,
                pivotAliasSequenceMap,
                configuration.getColumnAliasGeneratedMaxSize(),
                true
        );
        pivotAliasMap.add(alias);
        pivotForColumn.addValue(expressionNodePool.next().of(CONSTANT, token, 0, position), alias);
    }

    private void addPostJoinWhereClause(IQueryModel model, ExpressionNode node) {
        model.setPostJoinWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, model.getPostJoinWhereClause(), node));
    }

    // Adds to reached the columns of the projection that read the nested model, which the columns of the model the
    // expression reads reach, see reachedNestedReaders(), and returns whether the expression reads the nested model
    // itself: a name that is not a column of the model alone, as collectSameModelProjectionColumns() tells them apart.
    private boolean addReachedNestedReaders(
            @Nullable ExpressionNode node,
            IQueryModel model,
            IQueryModel nested,
            ObjList<QueryColumn> columns,
            IntHashSet reached
    ) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL) {
            final int index = keptWholeColumnIndexes.get(node.token);
            if (index < 0
                    || model.getAliasToColumnMap().get(node.token) == null
                    || nested.getAliasToColumnMap().contains(node.token)) {
                return true;
            }
            final IntHashSet nestedReaders = reachedNestedReaders(index, model, nested, columns);
            // past the limit of the work, addSameModelReaderOrigins() gives up the outputs of the projection
            if (takeKeptWholeWork(nestedReaders.size())) {
                reached.addAll(nestedReaders);
            }
            return false;
        }
        boolean isNestedRead = false;
        if (node.paramCount < 3) {
            isNestedRead = addReachedNestedReaders(node.lhs, model, nested, columns, reached);
            isNestedRead |= addReachedNestedReaders(node.rhs, model, nested, columns, reached);
        } else {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                isNestedRead |= addReachedNestedReaders(node.args.getQuick(i), model, nested, columns, reached);
            }
        }
        return isNestedRead;
    }

    // Adds the outputs of the view a column of a projection serves, origins, to those of a column of the projection
    // that column reads, see addSameModelReaderOrigins().
    private void addReaderOrigins(int reader, @Nullable IntHashSet origins) {
        IntHashSet readerOrigins = keptWholeReaderOrigins.getQuick(reader);
        if (readerOrigins == EVERY_OUTPUT) {
            return;
        }
        final IntHashSet ownOrigins = keptWholeColumnOrigins.getQuick(reader);
        if (origins == null || ownOrigins == null
                || !takeKeptWholeWork(readerOrigins == null ? ownOrigins.size() + origins.size() : origins.size())) {
            keptWholeReaderOrigins.setQuick(reader, EVERY_OUTPUT);
            return;
        }
        if (readerOrigins == null) {
            readerOrigins = nextKeptWholeSet();
            readerOrigins.addAll(ownOrigins);
            keptWholeReaderOrigins.setQuick(reader, readerOrigins);
        }
        readerOrigins.addAll(origins);
    }

    // Gives a model that projects and has no top-down columns the one column its rows need, so that it keeps that
    // column rather than every column, see QueryModel.getColumns(): the designated timestamp of its source if it
    // selects that as is, or else the narrowest column it selects as is, see scannedBytesPerRow(), the first of them
    // when several are as narrow. A column of a join counts as the designated timestamp only when it comes from the
    // first table of the join, which holds that timestamp: another table of the join may have a column of the name. A
    // model that selects no column as is keeps the column it computes from the fewest bytes of each row, see
    // addComputedRowColumn(). A model that reads a SAMPLE BY whose FILL fills empty buckets keeps every column, see
    // hasSampleByFill().
    private void addRowColumnIfNoTopDownColumns(IQueryModel model) {
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                || model.getTopDownColumns().size() > 0
                || hasSampleByFill(model)) {
            return;
        }
        CharSequence timestampName = null;
        for (IQueryModel m = model; m != null; m = m.getNestedModel()) {
            if (m.getTimestamp() != null) {
                timestampName = m.getTimestamp().token;
                break;
            }
        }
        final IQueryModel source = model.getNestedModel();
        QueryColumn rowColumn = null;
        int rowColumnBytes = Integer.MAX_VALUE;
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode ast = column.getAst();
            if (ast.type == LITERAL) {
                final CharSequence token = ast.token;
                // the name of the column, which a column of a join qualifies with the alias of its table
                final int nameLo = Chars.indexOfLastUnquoted(token, '.') + 1;
                if (timestampName != null
                        && Chars.equalsIgnoreCase(timestampName, token, nameLo, token.length())
                        && (nameLo == 0 || source == null || source.getModelAliasIndex(token, 0, nameLo - 1) < 1)) {
                    rowColumn = column;
                    break;
                }
                // The scan reads every value of the column it keeps: one of an array or VARCHAR column can cost many
                // times what a LONG does, most of all in a parquet partition, which the scan decodes.
                int columnType = column.getColumnType();
                if (columnType < 0 && source != null) {
                    columnType = getSourceColumnType(source, token);
                }
                final int bytes = scannedBytesPerRow(columnType);
                if (rowColumn == null || bytes < rowColumnBytes) {
                    rowColumn = column;
                    rowColumnBytes = bytes;
                }
            }
        }
        if (rowColumn != null) {
            addTopDownColumn(rowColumn.getAlias(), model);
        } else {
            addComputedRowColumn(model, source);
        }
    }

    // Adds to the positions every branch of the set operation whose first branch is model keeps, see
    // propagateTopDownColumns0(), the positions of the outputs that the columns at those positions read of their own
    // SELECT in any branch, such as that of a1 for a2 in SELECT i + 1 a1, a1 + 1 a2, and gives the first branch its
    // columns at the positions this adds. Each branch keeps the columns at the same positions and no other, so a
    // branch computes a column that reads another output of its SELECT only when every branch keeps that output too.
    // A column reads only outputs its SELECT lists before it, and a branch computes the columns it keeps in the order
    // it keeps them. The first branch keeps an output its column reads ahead of the column, see
    // collectSameModelProjectionColumns(), but the other branches keep their columns in the order of the first one, so
    // when one of them reads another output of its SELECT, every branch keeps the columns in the order of its SELECT.
    private void addSameModelOutputPositions(IQueryModel model, IntList positions) {
        final int keptCount = positions.size();
        boolean isSelectOrderRequired = false;
        // the list grows as the loop adds the outputs the columns at its positions read
        for (int i = 0; i < positions.size(); i++) {
            final int position = positions.getQuick(i);
            for (IQueryModel branch = model; branch != null; branch = branch.getUnionModel()) {
                // only a SELECT that computes its columns can read one of them in another, see addTopDownColumn()
                if (branch.getSelectModelType() != IQueryModel.SELECT_MODEL_VIRTUAL) {
                    continue;
                }
                final ObjList<QueryColumn> columns = branch.getBottomUpColumns();
                if (position < columns.size()
                        && collectSameModelOutputPositions(columns.getQuick(position).getAst(), branch, position, positions)
                        && branch != model) {
                    isSelectOrderRequired = true;
                }
            }
        }
        if (positions.size() == keptCount && !isSelectOrderRequired) {
            return;
        }
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = keptCount, n = positions.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(positions.getQuick(i));
            model.addTopDownColumn(column, column.getAlias());
            // every read needs the output, as it does the keys of a branch that groups
            recordKeptWholeOrigins(model, column.getAlias(), null);
        }
        final ObjList<QueryColumn> topDownColumns = model.getTopDownColumns();
        tempTopDownColumns.clear();
        for (int i = 0, n = positions.size(); i < n; i++) {
            tempTopDownColumns.extendAndSet(positions.getQuick(i), topDownColumns.getQuick(i));
        }
        positions.clear();
        for (int i = 0, n = tempTopDownColumns.size(); i < n; i++) {
            final QueryColumn column = tempTopDownColumns.getQuick(i);
            if (column != null) {
                topDownColumns.setQuick(positions.size(), column);
                positions.add(i);
            }
        }
        tempTopDownColumns.clear();
    }

    // Adds to the outputs of the view each column of the projection of a VIRTUAL model serves, see
    // emitKeptWholeProjection(), those of the columns of the model that read it, directly or through other columns
    // of the model: a read that names an output needs every column the columns of the output read. Only a column
    // that reads the nested model needs them, as the projection gives the nested model the columns such a column
    // reads, and the other columns read the nested model through it, see reachedNestedReaders(). This adds them once
    // per projection: walking the columns a column reads as each column is emitted would walk a chain of columns,
    // each of which reads the one before it, again for every column of the chain.
    private void addSameModelReaderOrigins(IQueryModel model, IQueryModel nested, ObjList<QueryColumn> columns, int columnCount) {
        if (model.getSelectModelType() != IQueryModel.SELECT_MODEL_VIRTUAL || columnCount < 2) {
            return;
        }
        keptWholeColumnIndexes.clear();
        keptWholeReachedReaders.clear();
        keptWholeReaderOrigins.clear();
        for (int i = 0; i < columnCount; i++) {
            keptWholeColumnIndexes.put(columns.getQuick(i).getAlias(), i);
            keptWholeReachedReaders.add(null);
            keptWholeReaderOrigins.add(null);
        }
        for (int i = 0; i < columnCount; i++) {
            final IntHashSet reached = reachedNestedReaders(i, model, nested, columns);
            final IntHashSet origins = keptWholeColumnOrigins.getQuick(i);
            for (int j = 0, n = reached.size(); j < n; j++) {
                final int reader = reached.get(j);
                if (reader != i) {
                    addReaderOrigins(reader, origins);
                }
            }
        }
        if (isKeptWholeWorkExhausted()) {
            // The sets of columns reached and of outputs may have stopped short of what the columns need, see
            // takeKeptWholeWork(), so every column of the projection serves every output, as one every read needs.
            for (int i = 0; i < columnCount; i++) {
                keptWholeColumnOrigins.setQuick(i, null);
            }
            return;
        }
        for (int i = 0; i < columnCount; i++) {
            final IntHashSet readerOrigins = keptWholeReaderOrigins.getQuick(i);
            if (readerOrigins != null) {
                keptWholeColumnOrigins.setQuick(i, readerOrigins == EVERY_OUTPUT ? null : readerOrigins);
            }
        }
    }

    private void addTimestampToProjection(
            CharSequence columnName,
            ExpressionNode columnAst,
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel windowModel
    ) throws SqlException {
        // add duplicate column names only to group-by model
        // taking into account that column is pre-aliased, e.g.
        // "col, col" will look like "col, col col1"

        LowerCaseCharSequenceObjHashMap<CharSequence> translatingAliasMap = translatingModel.getColumnNameToAliasMap();
        int index = translatingAliasMap.keyIndex(columnAst.token);
        if (index < 0) {
            // column is already being referenced by translating model
            final CharSequence translatedColumnName = translatingAliasMap.valueAtQuick(index);
            final CharSequence innerAlias = createColumnAlias(columnName, innerVirtualModel);
            final QueryColumn translatedColumn = nextColumn(innerAlias, translatedColumnName);
            innerVirtualModel.addBottomUpColumn(translatedColumn);

            // window model is used together with the inner model
            final CharSequence windowAlias = createColumnAlias(innerAlias, windowModel);
            final QueryColumn windowColumn = nextColumn(windowAlias, innerAlias);
            windowModel.addBottomUpColumn(windowColumn);
        } else {
            final CharSequence alias = createColumnAlias(columnName, translatingModel);
            addColumnToTranslatingModel(
                    queryColumnPool.next().of(alias, columnAst),
                    translatingModel,
                    innerVirtualModel,
                    baseModel
            );

            final QueryColumn translatedColumn = nextColumn(alias);

            // create column that references inner alias we just created
            innerVirtualModel.addBottomUpColumn(translatedColumn);
            windowModel.addBottomUpColumn(translatedColumn);
        }
    }

    private void addTopDownColumn(@Transient ExpressionNode node, IQueryModel model) {
        if (node != null && node.type == LITERAL) {
            final CharSequence columnName = node.token;
            final int dotIndex = Chars.indexOfLastUnquoted(columnName, '.');
            if (dotIndex == -1) {
                // When there is no dot in column name, it is still possible that column comes from
                // one of the join models. What we need to do here is to assign column to that model
                // which already have this column in alias map
                addTopDownColumn(columnName, model);
            } else {
                int modelIndex = model.getModelAliasIndex(node.token, 0, dotIndex);
                if (modelIndex < 0) {
                    // alias cannot be resolved; we will trust that the calling side will handle this
                    // in this context we do not have a model that is able to resolve table alias
                    return;
                }
                if (model == projectionJoinHolder && isWithheldFromProjection(modelIndex)) {
                    if (!isKeptWholeDryRun) {
                        recordWithheldColumn(model.getJoinModels().getQuick(modelIndex), node.token.subSequence(dotIndex + 1, node.token.length()));
                    }
                    return;
                }

                addTopDownColumn0(
                        node,
                        model.getJoinModels().getQuick(modelIndex),
                        node.token.subSequence(dotIndex + 1, node.token.length())
                );
            }
        }
    }

    private void addTopDownColumn(CharSequence columnName, IQueryModel model) {
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        final int joinCount = joinModels.size();
        for (int i = 0; i < joinCount; i++) {
            final IQueryModel m = joinModels.getQuick(i);
            final QueryColumn column = m.getAliasToColumnMap().get(columnName);
            if (column != null) {
                if (model == projectionJoinHolder && isWithheldFromProjection(i)) {
                    if (!isKeptWholeDryRun) {
                        recordWithheldColumn(m, columnName);
                    }
                    break;
                }
                switch (m.getSelectModelType()) {
                    case IQueryModel.SELECT_MODEL_NONE:
                        m.addTopDownColumn(queryColumnPool.next().of(columnName, nextLiteral(columnName)), columnName);
                        break;
                    case IQueryModel.SELECT_MODEL_VIRTUAL:
                        tempCharSequenceHashSet.clear();
                        collectSameModelProjectionColumns(column.getAst(), m);
                        m.addTopDownColumn(column, columnName);
                        break;
                    default:
                        m.addTopDownColumn(column, columnName);
                }
                recordKeptWholeOrigins(m, columnName, keptWholeEmittedOrigins);
                break;
            }
        }
    }

    // Adds the column the literal names to the top-down columns of the model, unless the literal names an output of the
    // projection, if any, which gives the model what the output reads, see emitLiteralsTopDown(). The nodes of an
    // expression a projection comes with, its WHERE clause, are not null.
    private void addTopDownColumn(@Transient ExpressionNode node, IQueryModel model, @Nullable IQueryModel projection) {
        if (projection == null || node.type != LITERAL || projection.getAliasToColumnMap().excludes(node.token)) {
            addTopDownColumn(node, model);
        }
    }

    private void addTopDownColumn0(@Transient ExpressionNode node, IQueryModel model, CharSequence name) {
        if (model.isTopDownNameMissing(name)) {
            model.addTopDownColumn(
                    queryColumnPool.next().of(
                            name,
                            expressionNodePool.next().of(node.type, name, node.precedence, node.position)
                    ),
                    name
            );
        }
        recordKeptWholeOrigins(model, name, keptWholeEmittedOrigins);
    }

    /**
     * Adds filters derived from transitivity of equals operation, for example,
     * if there is filter:
     * <p>
     * a.x = b.x and b.x = 10
     * <p>
     * derived filter would be:
     * <p>
     * a.x = 10
     * <p>
     * this filter is not explicitly mentioned, but it might help pre-filtering record sources
     * before hashing.
     */
    private void addTransitiveFilters(IQueryModel model, SqlExecutionContext sqlExecutionContext) {
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            IQueryModel joinModel = joinModels.getQuick(i);
            // Do not push transitive filters for joins in joinFilterBarriers (e.g., HORIZON JOIN)
            // as this would cause a filtered factory to be created for the slave, breaking time frame cursor support.
            if (joinFilterBarriers.contains(joinModel.getJoinType())) {
                continue;
            }
            // SPLICE is a temporal prevailing join: pushing a key-equality const into its slave drops
            // slave rows of other keys, shifting which slave row prevails at a master timestamp. Unlike
            // the RIGHT/FULL OUTER set joins, that prune is not result-neutral, so skip it. Guarding
            // here (rather than at the const registration in analyseEquals) also covers join chains
            // where the const is registered against a non-SPLICE nulling join but a separate SPLICE
            // join in the same level shares the key.
            if (joinModel.getJoinType() == IQueryModel.JOIN_SPLICE) {
                continue;
            }
            JoinContext jc = joinModel.getJoinContext();
            if (jc != null) {
                for (int k = 0, kn = jc.bNames.size(); k < kn; k++) {
                    CharSequence name = jc.bNames.getQuick(k);
                    final int sourceIndex = jc.bIndexes.getQuick(k);
                    tmpStringSink.clear();
                    tmpStringSink.put(sourceIndex).put(':').put(name);
                    final int provenance = constNameToIndex.get(tmpStringSink);
                    if (provenance != CharSequenceIntHashMap.NO_ENTRY_VALUE) {
                        final ExpressionNode constNode = constNameToNode.get(tmpStringSink);
                        final CharSequence token = constNameToToken.get(tmpStringSink);
                        final boolean isTransitiveFilterSafe;
                        if (isNullingExecOrderValid) {
                            final int boundaryModelIndex = nullingAnchorByExecPos.getQuick(nullingExecPosByModel.getQuick(sourceIndex));
                            final int boundaryExecPos = boundaryModelIndex > -1
                                    ? nullingExecPosByModel.getQuick(boundaryModelIndex)
                                    : -1;
                            final int targetExecPos = nullingExecPosByModel.getQuick(jc.slaveIndex);
                            if (boundaryExecPos < 0) {
                                isTransitiveFilterSafe = true;
                            } else if (targetExecPos < boundaryExecPos) {
                                isTransitiveFilterSafe = joinOps.get(token) != JOIN_OP_EQUAL
                                        || (provenance != 0 && nullingExecPosByModel.getQuick(provenance) < boundaryExecPos)
                                        || isNullRejectingJoinConstant(joinModels, sourceIndex, name, constNode, sqlExecutionContext);
                            } else {
                                isTransitiveFilterSafe = provenance == 0
                                        && (joinOps.get(token) != JOIN_OP_EQUAL
                                        || isNullRejectingJoinConstant(joinModels, sourceIndex, name, constNode, sqlExecutionContext));
                            }
                        } else {
                            isTransitiveFilterSafe = masterNullingJoinIndex(sourceIndex) < 0
                                    && !hasNonEquiNullingJoin;
                        }
                        if (!isTransitiveFilterSafe) {
                            continue;
                        }
                        OperatorExpression op = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence())
                                .getOperatorDefinition(token);
                        ExpressionNode node = expressionNodePool.next().of(OPERATION, op.operator.token, op.precedence, 0);
                        node.lhs = jc.aNodes.getQuick(k);
                        node.rhs = constNode;
                        node.paramCount = 2;
                        addWhereNode(model, jc.slaveIndex, node);
                    }
                }
            }
        }
    }

    private void addWhereNode(IQueryModel model, int joinModelIndex, ExpressionNode node) {
        addWhereNode(model.getJoinModels().getQuick(joinModelIndex), node);
    }

    private void addWhereNode(IQueryModel model, ExpressionNode node) {
        model.setWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, model.getWhereClause(), node));
    }

    /**
     * Move fields that belong to slave table to left and parent fields
     * to right of equals operator.
     */
    private void alignJoinClauses(IQueryModel parent) {
        ObjList<IQueryModel> joinModels = parent.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            JoinContext jc = joinModels.getQuick(i).getJoinContext();
            if (jc != null) {
                int index = jc.slaveIndex;
                for (int k = 0, kc = jc.aIndexes.size(); k < kc; k++) {
                    if (jc.aIndexes.getQuick(k) != index) {
                        int idx = jc.aIndexes.getQuick(k);
                        CharSequence name = jc.aNames.getQuick(k);
                        ExpressionNode node = jc.aNodes.getQuick(k);

                        jc.aIndexes.setQuick(k, jc.bIndexes.getQuick(k));
                        jc.aNames.setQuick(k, jc.bNames.getQuick(k));
                        jc.aNodes.setQuick(k, jc.bNodes.getQuick(k));

                        jc.bIndexes.setQuick(k, idx);
                        jc.bNames.setQuick(k, name);
                        jc.bNodes.setQuick(k, node);
                    }
                }
            }
        }
    }

    /**
     * Checks that all the order by advice tokens appear as columns for this join model.
     *
     * @param model         model to check
     * @param orderByAdvice advice
     * @return all orders by advice appear in the model columns list
     */
    private boolean allAdviceIsForThisTable(IQueryModel model, ObjList<ExpressionNode> orderByAdvice) {
        CharSequence alias;
        LowerCaseCharSequenceObjHashMap<QueryColumn> columnMap = model.getAliasToColumnMap();
        for (int i = 0, n = orderByAdvice.size(); i < n; i++) {
            alias = orderByAdvice.getQuick(i).token;
            if (!columnMap.contains(alias)) {
                return false;
            }
        }
        return true;
    }

    private boolean allLiteralsMatchBranch(ExpressionNode node, LowerCaseCharSequenceObjHashMap<QueryColumn> branchColumns) {
        if (node == null) {
            return true;
        }
        if (node.type == LITERAL) {
            int len = node.token.length();
            int dotPos = Chars.lastIndexOf(node.token, 0, len, '.');
            if (branchColumns.excludes(node.token, dotPos + 1, len)) {
                return false;
            }
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!allLiteralsMatchBranch(node.args.getQuick(i), branchColumns)) {
                return false;
            }
        }
        return allLiteralsMatchBranch(node.lhs, branchColumns)
                && allLiteralsMatchBranch(node.rhs, branchColumns);
    }

    //checks join equality condition and pushes it to optimal join contexts (could be a different join context)
    //NOTE on LEFT/RIGHT JOIN :
    // - left/right join condition MUST remain as is otherwise it'll produce wrong results
    // - only predicates relating to LEFT table may be pushed down
    // - predicates on both or right table may be added to post join clause as long as they're marked properly (via ExpressionNode.isOuterJoinPredicate)
    private void analyseEquals(IQueryModel parent, ExpressionNode node, boolean innerPredicate, IQueryModel joinModel, int joinIndex) throws SqlException {
        traverseNamesAndIndices(parent, node);
        int aSize = literalCollectorAIndexes.size();
        int bSize = literalCollectorBIndexes.size();
        // Record predicate origin so later stages (assignFilters, moveWhereInsideSubQueries)
        // can tell an inner-join ON conjunct apart from a WHERE predicate.
        node.innerPredicate = innerPredicate;

        JoinContext jc;
        boolean canMovePredicate = joinBarriers.excludes(joinModel.getJoinType());
        //the switch code below assumes expression are simple column references
        if (literalCollector.functionCount > 0
                && hasUnsupportedFunctionOrOperationInEquals(node, aSize, bSize)) {
            if (canMovePredicate) {
                parent.addParsedWhereNode(node, innerPredicate);
            } else {
                addOuterJoinExpression(parent, joinModel, joinIndex, node);
            }
            return;
        }

        switch (aSize) {
            case 0:
                if (!canMovePredicate) {
                    addOuterJoinExpression(parent, joinModel, joinIndex, node);
                    break;
                }
                if (bSize == 1
                        && literalCollector.nullCount == 0
                        // the table must not be OUTER or ASOF joined
                        && joinBarriers.excludes(parent.getJoinModels().get(literalCollectorBIndexes.get(0)).getJoinType())
                ) {
                    final int bColIndex = literalCollectorBIndexes.get(0);
                    final CharSequence cs = literalCollectorBNames.getQuick(0);
                    final int nullingJoinIndex = masterNullingJoinIndex(bColIndex);
                    // Defer a single-model inner ON conjunct until assignFilters has the final order.
                    // It may push to the source only when doing so cannot change the match set of a
                    // nulling join before the conjunct's INNER origin. A reordering non-equi RIGHT/FULL
                    // OUTER (hasNonEquiNullingJoin) executes last after homogenizing to CROSS, so it can
                    // NULL-extend even a table masterNullingJoinIndex misses in model order.
                    if (joinIndex >= 0 || (nullingJoinIndex < 0 && !hasNonEquiNullingJoin)) {
                        // single table reference + constant
                        jc = contextPool.next();
                        jc.slaveIndex = bColIndex;

                        if (joinIndex >= 0) {
                            parent.addParsedWhereNode(node, innerPredicate);
                        } else {
                            addWhereNode(parent, jc.slaveIndex, node);
                        }
                        addJoinContext(parent, jc);

                        registerTransitiveFilterFact(
                                cs,
                                jc.slaveIndex,
                                node.lhs,
                                innerPredicate ? joinIndex : -1,
                                node.token
                        );
                    } else {
                        // Keep the predicate post-join. Register a non-null literal constant for the
                        // transitive slave prune ONLY when a model-order master-nulling join makes it
                        // result-neutral (RIGHT/FULL OUTER set joins; addTransitiveFilters skips SPLICE).
                        // With only a reordering non-equi CROSS join (nullingJoinIndex < 0), the prune is
                        // not neutral, so skip registration. A bind variable is excluded: it can be NULL
                        // at runtime, and `null = null` is TRUE, so pushing it would change which rows survive.
                        parent.addParsedWhereNode(node, innerPredicate);
                        if (nullingJoinIndex >= 0 && node.lhs.type == CONSTANT) {
                            registerTransitiveFilterFact(
                                    cs,
                                    bColIndex,
                                    node.lhs,
                                    -1,
                                    node.token
                            );
                        }
                    }
                } else {
                    parent.addParsedWhereNode(node, innerPredicate);
                }
                break;
            case 1:
                jc = contextPool.next();
                int lhi = literalCollectorAIndexes.get(0);
                if (bSize == 1) {
                    int rhi = literalCollectorBIndexes.get(0);
                    if (lhi == rhi) {
                        // single table reference
                        jc.slaveIndex = lhi;
                        if (canMovePredicate) {
                            if (joinIndex >= 0) {
                                // assignFilters uses the final execution order to choose the source or
                                // the logical INNER origin without evaluating the predicate twice.
                                parent.addParsedWhereNode(node, innerPredicate);
                            } else if (masterNullingJoinIndex(lhi) >= 0 || hasNonEquiNullingJoin) {
                                // a.c1 = a.c2 on a master-nulled table: defer to assignFilters so the
                                // post-join anchor is chosen in execution order (WHERE-origin only).
                                // Also defers when a reordering non-equi RIGHT/FULL OUTER NULL-extends
                                // lhi out of model order; pushing would empty lhi and change which rows
                                // that join NULL-extends, leaking NULL-master rows. Checked before the
                                // barrier-slave branch below: when lhi is itself barrier-joined but a
                                // further nulling join sits above it, that branch would anchor at lhi's
                                // own join, below the nulling join, and leak.
                                parent.addParsedWhereNode(node, innerPredicate);
                            } else if (jc.slaveIndex != joinIndex &&
                                    !isWherePushableBelowJoin(parent.getJoinModels().get(jc.slaveIndex).getJoinType(), node)) {
                                // we can't push anything into another barrier join, see isWherePushableBelowJoin()
                                addPostJoinWhereClause(parent.getJoinModels().getQuick(jc.slaveIndex), node);
                            } else {
                                addWhereNode(parent, lhi, node);
                            }
                        } else {
                            // For an outer/asof barrier, both sides reference the same
                            // table so there's no equi-join to extract; route the predicate
                            // to the join's outer-join expression clause to keep its
                            // filtering effect (mirror of the bSize == 0 branch below).
                            addOuterJoinExpression(parent, joinModel, joinIndex, node);
                        }
                        return;
                    } else if (lhi < rhi) {
                        // we must align "a" nodes with slave index
                        // compiler will always be checking "a" columns
                        // against metadata of the slave the context is assigned to
                        jc.aNodes.add(node.lhs);
                        jc.bNodes.add(node.rhs);
                        jc.aNames.add(literalCollectorANames.getQuick(0));
                        jc.bNames.add(literalCollectorBNames.getQuick(0));
                        jc.aIndexes.add(lhi);
                        jc.bIndexes.add(rhi);
                        jc.slaveIndex = rhi;
                        jc.parents.add(lhi);
                    } else {
                        jc.aNodes.add(node.rhs);
                        jc.bNodes.add(node.lhs);
                        jc.aNames.add(literalCollectorBNames.getQuick(0));
                        jc.bNames.add(literalCollectorANames.getQuick(0));
                        jc.aIndexes.add(rhi);
                        jc.bIndexes.add(lhi);
                        jc.slaveIndex = lhi;
                        jc.parents.add(rhi);
                    }

                    if (canMovePredicate || (jc.slaveIndex == joinIndex && parent.getJoinModels().get(joinIndex).getJoinType() != IQueryModel.JOIN_WINDOW)) {
                        if (joinIndex < 0 && (masterNullingJoinIndex(lhi) >= 0 || masterNullingJoinIndex(rhi) >= 0 || hasNonEquiNullingJoin)) {
                            // A two-table WHERE equality folds into an inner-join key, applied before a
                            // downstream master-nulling join NULL-extends t0/t1; the NULL-master rows then
                            // bypass it and leak. Defer to assignFilters, which anchors it post-join in
                            // execution order. Checked before the barrier-slave branch below: when the
                            // higher table is itself barrier-joined but a further nulling join sits above
                            // it, that branch would anchor at the higher table's own join, below the
                            // nulling join, and leak.
                            parent.addParsedWhereNode(node, innerPredicate);
                        } else if (jc.slaveIndex != joinIndex && joinBarriers.contains(parent.getJoinModels().get(jc.slaveIndex).getJoinType())) {
                            //we can't push anything into another left/right join
                            addPostJoinWhereClause(parent.getJoinModels().getQuick(jc.slaveIndex), node);
                        } else {
                            addJoinContext(parent, jc);
                            // lhi == rhi returned above, so we are guaranteed to have two
                            // distinct tables here.
                            linkDependencies(parent, Math.min(lhi, rhi), Math.max(lhi, rhi));
                        }
                    } else {
                        addOuterJoinExpression(parent, joinModel, joinIndex, node);
                    }
                } else if (bSize == 0
                        && literalCollector.nullCount == 0
                        && joinBarriers.excludes(parent.getJoinModels().get(literalCollectorAIndexes.get(0)).getJoinType())) {
                    // single table reference + constant
                    if (!canMovePredicate) {
                        addOuterJoinExpression(parent, joinModel, joinIndex, node);
                        break;
                    }
                    final CharSequence cs = literalCollectorANames.getQuick(0);
                    final int nullingJoinIndex = masterNullingJoinIndex(lhi);
                    if (joinIndex >= 0 || (nullingJoinIndex < 0 && !hasNonEquiNullingJoin)) {
                        jc.slaveIndex = lhi;
                        if (joinIndex >= 0) {
                            parent.addParsedWhereNode(node, innerPredicate);
                        } else {
                            addWhereNode(parent, lhi, node);
                        }
                        addJoinContext(parent, jc);

                        registerTransitiveFilterFact(
                                cs,
                                lhi,
                                node.rhs,
                                innerPredicate ? joinIndex : -1,
                                node.token
                        );
                    } else {
                        // Keep post-join. Register a non-null literal constant for the transitive slave
                        // prune ONLY when a model-order master-nulling join makes it result-neutral
                        // (RIGHT/FULL OUTER; skipped for SPLICE in addTransitiveFilters; see the case 0
                        // branch). With only a reordering non-equi CROSS join (nullingJoinIndex < 0) the
                        // prune is not neutral, so skip it. A bind variable is excluded for the same reason.
                        parent.addParsedWhereNode(node, innerPredicate);
                        if (nullingJoinIndex >= 0 && node.rhs.type == CONSTANT) {
                            registerTransitiveFilterFact(
                                    cs,
                                    lhi,
                                    node.rhs,
                                    -1,
                                    node.token
                            );
                        }
                    }
                } else {
                    if (canMovePredicate) {
                        parent.addParsedWhereNode(node, innerPredicate);
                    } else {
                        addOuterJoinExpression(parent, joinModel, joinIndex, node);
                    }
                }
                break;
            default:
                if (canMovePredicate) {
                    parent.addParsedWhereNode(node, innerPredicate);
                } else {
                    addOuterJoinExpression(parent, joinModel, joinIndex, node);
                }
                break;
        }
    }

    private void analyseRegex(
            IQueryModel parent,
            ExpressionNode node,
            boolean innerPredicate,
            boolean isTransitiveFilterFact,
            int modelOnJoinIndex
    ) throws SqlException {
        traverseNamesAndIndices(parent, node);
        node.innerPredicate = innerPredicate;

        if (isTransitiveFilterFact
                && literalCollector.nullCount == 0
                && node.paramCount == 2
                && node.lhs.type == LITERAL) {
            int aSize = literalCollectorAIndexes.size();
            int bSize = literalCollectorBIndexes.size();
            if (aSize == 1 && bSize == 0) {
                CharSequence name = literalCollectorANames.getQuick(0);
                registerTransitiveFilterFact(
                        name,
                        literalCollectorAIndexes.get(0),
                        node.rhs,
                        modelOnJoinIndex,
                        node.token
                );
            }
        }
    }

    private void applyModelOnOrderingConstraints(IQueryModel parent) {
        for (int i = 2 * tempExprs.size(), n = tempIntList.size(); i < n; i += 2) {
            addOrderingConstraint(parent, tempIntList.getQuick(i), tempIntList.getQuick(i + 1));
        }
    }

    private void assignFilters(IQueryModel parent) throws SqlException {
        tablesSoFar.clear();
        postFilterRemoved.clear();
        postFilterTableRefs.clear();
        final IntList modelOnJoinIndexes = tempCrossIndexes;
        modelOnJoinIndexes.clear();
        // refresh the per-level anchors now that reorderTables has populated the execution order
        precomputeNullingJoinAnchors(parent);

        literalCollector.withModel(parent);
        ObjList<ExpressionNode> filterNodes = parent.getParsedWhere();
        // collect table indexes from each part of global filter
        int pc = filterNodes.size();
        for (int i = 0; i < pc; i++) {
            final ExpressionNode filterNode = filterNodes.getQuick(i);
            IntHashSet indexes = intHashSetPool.next();
            literalCollector.resetCounts();
            traversalAlgo.traverse(filterNode, literalCollector.to(indexes));
            modelOnJoinIndexes.add(modelOnJoinIndexAfterNullingBoundary(filterNode));
            postFilterTableRefs.add(indexes);
        }

        IntList ordered = parent.getOrderedJoinModels();
        // match table references to a set of table in join order
        for (int i = 0, n = ordered.size(); i < n; i++) {
            int index = ordered.getQuick(i);
            tablesSoFar.add(index);

            for (int k = 0; k < pc; k++) {
                if (postFilterRemoved.contains(k)) {
                    continue;
                }

                final ExpressionNode node = filterNodes.getQuick(k);

                IntHashSet refs = postFilterTableRefs.getQuick(k);
                int rs = refs.size();
                final int modelOnJoinIndex = modelOnJoinIndexes.getQuick(k);
                if (modelOnJoinIndex >= 0) {
                    // Pushing this predicate to its source would change an intervening nulling join's
                    // match set. Keep the original gate at its logical INNER origin instead.
                    postFilterRemoved.add(k);
                    addPostJoinWhereClause(parent.getJoinModels().getQuick(modelOnJoinIndex), node);
                } else if (rs == 0) {
                    // condition has no table references
                    postFilterRemoved.add(k);
                    parent.setConstWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, parent.getConstWhereClause(), node));
                } else if (rs == 1 && // single table reference, and the table's own join lets it filter the table
                        isWherePushableBelowJoin(parent.getJoinModels().getQuick(refs.get(0)).getJoinType(), node)) {
                    // Only a WHERE predicate is held back from a master-nulling join; an inner-join ON
                    // conjunct gates that inner join, which runs first, so it pushes down as usual.
                    final int nullingJoinIndex = node.innerPredicate ? -1 : masterNullingJoinIndexInOrder(refs.get(0));
                    if (nullingJoinIndex < 0) {
                        // get single table reference out of the way right away
                        // we don't have to wait until "our" table comes along
                        addWhereNode(parent, refs.get(0), node);
                    } else {
                        // the table sits on the master side of a downstream master-nulling join
                        // (SPLICE/FULL/RIGHT OUTER or its homogenized CROSS variant), which
                        // NULL-extends it; keep the predicate as a post-join filter so NULL-master
                        // rows are removed rather than pushing it into the sub-query
                        addPostJoinWhereClause(parent.getJoinModels().getQuick(nullingJoinIndex), node);
                    }
                    postFilterRemoved.add(k);
                } else {
                    boolean qualifies = true;
                    int maxRef = -1;
                    // check if filter references table processed so far
                    for (int y = 0; y < rs; y++) {
                        final int ref = refs.get(y);
                        if (tablesSoFar.excludes(ref)) {
                            qualifies = false;
                            break;
                        }
                        if (ref > maxRef) {
                            maxRef = ref;
                        }
                    }
                    if (qualifies) {
                        postFilterRemoved.add(k);
                        // Hold a WHERE predicate past any later master-nulling join (SPLICE/FULL/
                        // RIGHT OUTER or its homogenized CROSS variant) that NULL-extends the tables
                        // joined so far; anchoring at i (where the last referenced table joins) would
                        // leak its NULL-master rows. An ON conjunct gates its own join, which runs
                        // first, so it stays anchored at i.
                        int anchorIndex = index;
                        if (!node.innerPredicate) {
                            // isNullingExecOrderValid holds here in practice: assignFilters runs after
                            // reorderTables, whose low->high edge canonicalization yields a full permutation.
                            // The model-order branch defensively mirrors the pre-reorder siblings.
                            final int nullingIndex = isNullingExecOrderValid
                                    ? nullingAnchorByModelPos.getQuick(index)
                                    : masterNullingJoinIndex(maxRef);
                            if (nullingIndex > -1) {
                                anchorIndex = nullingIndex;
                            }
                        }
                        addPostJoinWhereClause(parent.getJoinModels().getQuick(anchorIndex), node);
                    }
                }
            }
        }
        assert postFilterRemoved.size() == pc;
    }

    // The model for the following SQL:
    // select * from t1 union all select * from t2 order by x
    // will have "order by" clause on the last model of the union linked list.
    // Semantically, order by must be executed after union. To get there, we will
    // create outer model(s) for the union block and move "order by" there.
    private IQueryModel bubbleUpOrderByAndLimitFromUnion(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return model;
        }
        // Every branch, not only the first two, can read a set operation of its own through its
        // nested or join models, and that set operation's trailing ORDER BY and LIMIT apply to
        // all of it, not to its last branch.
        for (IQueryModel branch = model; branch != null; branch = branch.getUnionModel()) {
            final IQueryModel nested = branch.getNestedModel();
            if (nested != null) {
                final IQueryModel bubbled = bubbleUpOrderByAndLimitFromUnion(nested);
                if (bubbled != nested) {
                    branch.setNestedModel(bubbled);
                }
            }

            final ObjList<IQueryModel> joinModels = branch.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                final IQueryModel bubbled = bubbleUpOrderByAndLimitFromUnion(joinModel);
                // A join model reads a set operation through its nested model and never heads
                // one, so the call rewrites the models below it and returns it.
                assert bubbled == joinModel;
            }
        }

        IQueryModel m = model.getUnionModel();
        if (m != null) {
            // find order by clauses
            do {
                if (m.getUnionModel() == null) {
                    // last model in the linked list
                    IQueryModel un = m.getNestedModel();
                    if (un != null) {
                        int n = un.getOrderBy().size();
                        // order by clause is on the nested model
                        final ObjList<ExpressionNode> orderBy = un.getOrderBy();
                        final IntList orderByDirection = un.getOrderByDirection();
                        // limit is on the parent model
                        final ExpressionNode limitLo = m.getLimitLo();
                        final ExpressionNode limitHi = m.getLimitHi();

                        if (n > 0 || limitHi != null || limitLo != null) {
                            // we have some order by clauses to move
                            IQueryModel _nested = queryModelPool.next();
                            for (int i = 0; i < n; i++) {
                                _nested.addOrderBy(orderBy.getQuick(i), orderByDirection.getQuick(i));
                            }
                            orderBy.clear();
                            orderByDirection.clear();
                            m.setLimit(null, null);
                            _nested.setNestedModel(model);
                            IQueryModel _model = queryModelPool.next();
                            _model.setNestedModel(_nested);
                            // the wrappers stand for the set operation, so they report errors at
                            // the position of its first model
                            _nested.setModelPosition(model.getModelPosition());
                            _model.setModelPosition(model.getModelPosition());
                            SqlUtil.addSelectStar(_model, queryColumnPool, expressionNodePool);
                            _model.setLimit(limitLo, limitHi);
                            return replaceAndTransferDependents(model, _model);
                        }
                    }
                    break;
                }

                m = m.getUnionModel();
            } while (true);
        }
        return model;
    }

    // pushing predicates to sample by model is only allowed for sample by fill none align to calendar and expressions on non-timestamp columns
    // pushing for other fill options or sample by first observation could alter a result
    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    private boolean canPushToSampleBy(final IQueryModel model, ObjList<CharSequence> expressionColumns) {
        ObjList<ExpressionNode> fill = model.getSampleByFill();
        int fillCount = fill.size();
        boolean isFillNone = fillCount == 0 || (fillCount == 1 && isNoneKeyword(fill.getQuick(0).token));

        if (!isFillNone || model.getSampleByOffset() == null) {
            return false;
        }

        CharSequence timestamp = findTimestamp(model);
        if (timestamp == null) {
            return true;
        }

        for (int i = 0, n = expressionColumns.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(expressionColumns.get(i), timestamp)) {
                return false;
            }
        }

        return true;
    }

    private QueryColumn chaseLateralOrigin(IQueryModel joinModel, QueryColumn column) {
        IQueryModel layer = joinModel;
        QueryColumn current = column;
        while (current != null && current.getAst() != null && current.getAst().type == LITERAL) {
            CharSequence token = current.getAst().token;
            IQueryModel next = layer.getNestedModel();
            while (next != null && next.getBottomUpColumns().size() == 0 && next.getJoinModels().size() <= 1) {
                next = next.getNestedModel();
            }
            if (next == null) {
                return current;
            }
            QueryColumn definition = findOutputColumn(next, token);
            IQueryModel definitionLayer = next;
            if (definition == null) {
                ObjList<IQueryModel> branches = next.getJoinModels();
                int dot = Chars.indexOfLastUnquoted(token, '.');
                if (dot > -1) {
                    int index = next.getModelAliasIndex(token, 0, dot);
                    if (index > -1) {
                        definitionLayer = branches.getQuick(index);
                        definition = definitionLayer.getAliasToColumnMap().get(token, dot + 1, token.length());
                    }
                } else {
                    for (int i = 0, n = branches.size(); i < n; i++) {
                        IQueryModel branch = branches.getQuick(i);
                        if (branch == next) {
                            continue;
                        }
                        QueryColumn branchColumn = branch.getAliasToColumnMap().get(token);
                        if (branchColumn != null) {
                            if (definition != null) {
                                return current;
                            }
                            definition = branchColumn;
                            definitionLayer = branch;
                        }
                    }
                }
            }
            if (definition == null) {
                return current;
            }
            layer = definitionLayer;
            current = definition;
        }
        return current;
    }

    // The optimiser creates the cursor factories of a sub-query nested in a view's PIVOT IN subquery before it knows
    // whether the subquery's plan keeps the sub-query, which it does not for one in a column that nothing reads. So
    // it records what such a factory may not run instead of rejecting it, see optimiseExpressionModels(). Code
    // generation detaches the factories it takes into the plan from their models, see tableFactoryModelsInFlight:
    // once it has generated the subquery's plan, this rejects the ones the plan reads, before their cursors open.
    private void checkDeferredViewMetadataRequirements() throws SqlException {
        for (int i = 0, n = tableFactoryDeferredRequirementsInFlight.size(); i < n; i++) {
            final SqlExecutionRequirements requirements = tableFactoryDeferredRequirementsInFlight.getQuick(i);
            if (requirements != null && tableFactoryModelsInFlight.getQuick(i).getTableNameFunction() != tableFactoriesInFlight.getQuick(i)) {
                requirements.checkViewMetadataSubquery();
            }
        }
    }

    private boolean checkForChildAggregates(ExpressionNode node) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    // Skip window functions - they have windowContext set even if function name is also aggregate
                    if (node.rhs.type == FUNCTION && node.rhs.windowExpression == null
                            && functionParser.getFunctionFactoryCache().isGroupBy(node.rhs.token)) {
                        return true;
                    }
                    sqlNodeStack.push(node.rhs);
                }

                if (node.lhs != null) {
                    // Skip window functions - they have windowContext set even if function name is also aggregate
                    if (node.lhs.type == FUNCTION && node.lhs.windowExpression == null
                            && functionParser.getFunctionFactoryCache().isGroupBy(node.lhs.token)) {
                        return true;
                    }
                    node = node.lhs;
                } else if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            } else {
                // for nodes with paramCount >= 3, arguments are stored in args list (e.g., CASE expressions)
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        // Skip window functions - they have windowContext set even if function name is also aggregate
                        if (arg.type == FUNCTION && arg.windowExpression == null
                                && functionParser.getFunctionFactoryCache().isGroupBy(arg.token)) {
                            return true;
                        }
                        sqlNodeStack.push(arg);
                    }
                }
                if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            }
        }
        return false;
    }

    /**
     * Checks whether the given advice is for one table only i.e. consistent table prefix.
     *
     * @param orderByAdvice the given advice
     * @return whether the prefix is consistent or not
     */
    private boolean checkForConsistentPrefix(ObjList<ExpressionNode> orderByAdvice) {
        CharSequence prefix = "";
        for (int i = 0, n = orderByAdvice.size(); i < n; i++) {
            CharSequence token = orderByAdvice.getQuick(i).token;
            int loc = Chars.indexOfLastUnquoted(token, '.');
            if (loc > -1) {
                if (prefix.isEmpty()) {
                    prefix = token.subSequence(0, loc);
                } else if (!Chars.equalsIgnoreCase(prefix, token, 0, loc)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Checks for a dot in the token.
     *
     * @param orderByAdvice the given advice
     * @return whether dot is present or not
     */
    private boolean checkForDot(ObjList<ExpressionNode> orderByAdvice) {
        for (int i = 0, n = orderByAdvice.size(); i < n; i++) {
            if (Chars.indexOfLastUnquoted(orderByAdvice.getQuick(i).token, '.') > -1) {
                return true;
            }
        }
        return false;
    }

    /**
     * Checks if the expression tree contains window functions (with OVER clause)
     * or pure window function names (without OVER clause, e.g., row_number, rank).
     * This is used for validation where the OVER clause might have been lost during parsing.
     * Functions that can be both aggregates and window functions (like sum, count) are not
     * flagged here unless they have an OVER clause.
     */
    private boolean checkForWindowFunctionsOrNames(ExpressionNode node) {
        FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
        sqlNodeStack.clear();
        while (node != null) {
            if (node.windowExpression != null) {
                return true;
            }
            // Check for pure window function names (row_number, rank, etc.) - not aggregate functions
            if (node.type == FUNCTION && cache.isPureWindowFunction(node.token)) {
                return true;
            }
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    if (node.rhs.windowExpression != null ||
                            (node.rhs.type == FUNCTION && cache.isPureWindowFunction(node.rhs.token))) {
                        return true;
                    }
                    sqlNodeStack.push(node.rhs);
                }

                if (node.lhs != null) {
                    if (node.lhs.windowExpression != null ||
                            (node.lhs.type == FUNCTION && cache.isPureWindowFunction(node.lhs.token))) {
                        return true;
                    }
                    node = node.lhs;
                } else if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            } else {
                // for nodes with paramCount >= 3, arguments are stored in args list (e.g., CASE expressions)
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        if (arg.windowExpression != null ||
                                (arg.type == FUNCTION && cache.isPureWindowFunction(arg.token))) {
                            return true;
                        }
                        sqlNodeStack.push(arg);
                    }
                }
                if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            }
        }
        return false;
    }

    private boolean checkIfTranslatingModelIsRedundant(
            boolean useInnerModel,
            boolean useGroupByModel,
            boolean useWindowModel,
            boolean useWindowJoinModel,
            boolean useHorizonJoinModel,
            boolean forceTranslatingModel,
            boolean checkTranslatingModel,
            IQueryModel translatingModel
    ) {
        // check if the translating model is redundant, e.g.
        // that it neither chooses between tables nor renames columns
        boolean translationIsRedundant = (useInnerModel || useGroupByModel || useWindowModel || useWindowJoinModel || useHorizonJoinModel) && !forceTranslatingModel;
        if (translationIsRedundant && checkTranslatingModel) {
            for (int i = 0, n = translatingModel.getBottomUpColumns().size(); i < n; i++) {
                QueryColumn column = translatingModel.getBottomUpColumns().getQuick(i);
                if (!Chars.equalsIgnoreCase(column.getAst().token, column.getAlias())) {
                    translationIsRedundant = false;
                    break;
                }
            }
        }
        return translationIsRedundant;
    }

    private QueryColumn checkSimpleIntegerColumn(ExpressionNode column, IQueryModel model) {
        if (column == null || column.type != LITERAL) {
            return null;
        }

        CharSequence tok = column.token;
        final int dot = Chars.indexOfLastUnquoted(tok, '.');
        QueryColumn qc = getQueryColumn(model, tok, dot);

        if (qc != null &&
                (qc.getColumnType() == ColumnType.BYTE ||
                        qc.getColumnType() == ColumnType.SHORT ||
                        qc.getColumnType() == ColumnType.INT ||
                        qc.getColumnType() == ColumnType.LONG)) {
            return qc;
        }
        return null;
    }

    /**
     * Clears the window function hash map and resets the column list pool.
     */
    private void clearWindowFunctionHashMap() {
        windowFunctionHashMap.clear();
        windowColumnListPool.clear();
        referencedAliasesSet.clear();
    }

    /**
     * Returns a copy of a projection column's AST for use as an explicit GROUP BY
     * key that names the column by alias or position. The GROUP BY loop in
     * rewriteSelectClause0() hands the key to emitLiterals(), which rewrites its
     * literals to translating model aliases in place. Without the copy, that
     * rewrite would also strip the table prefixes from the projection column,
     * and rewriteSelect0HandleOperation() would then fail to resolve an
     * unqualified name that more than one joined table carries.
     */
    private ExpressionNode cloneProjectionAstForGroupBy(QueryColumn qc) {
        return deepClone(expressionNodePool, qc.getAst());
    }

    /**
     * Choose models are required in 3 specific cases:
     * - Column duplicating.
     * - Column reordering.
     * - Column hiding. Nested model might select more columns for the purpose of using them for
     * ordering. But the ordered column is not visible to the user and hidden by the select model.
     * - Multiplexing joined tables.
     * <p>
     * It is conceivable that the optimiser creates degenerate cases of "choose" models:
     * - Column renaming
     * - No-op, e.g. selecting the exact same columns as the nested models
     * - Choose model stacking, e.g. choose->choose->group by
     * <p>
     * This particular method implementation deals with stacked models.
     * <p>
     * Limitation: this does not collapse top-down-model, which makes it
     * necessary to call this method before top-down-models.
     *
     * @param model the starting model.
     */
    // Rewrites `LATEST ON` over the parser's scalar EXPIRE ROWS wrapper so it reads the physical
    // table directly. It returns the same rows in the same column order. Ordinary sub-queries and
    // views without scalar expiry keep their previous plans, even when structurally identical.
    //
    // The direct read reaches generateLatestByTableQuery, whose factories keep the table's DESIGNATED
    // TIMESTAMP and emit in timestamp order. A sub-query base instead produces
    // LatestByLightRecordCursorFactory, which emits one row per partition key in map-insertion order
    // and therefore publishes no designated timestamp (see the comment on that class). SAMPLE BY and
    // ASOF/LT/SPLICE JOIN above that output can fail with "TIMESTAMP column is required but not
    // provided"; ORDER BY timestamp needs a real sort rather than elision. Adding scalar expiry must
    // not break previously valid timestamp-dependent queries merely because the parser inserted a
    // wrapper. The rewrite therefore covers every key type, not just indexed SYMBOLs.
    //
    // Deliberate tradeoff: direct latest-by evaluates residual filters row by row instead of using the
    // sub-query's async/JIT filter. Selective full-scan expiry queries can be slower. Scoping the rewrite
    // by parser provenance contains that cost to scalar-expiry reads; it also gives up the general
    // indexed-subquery speedup. Do not widen this gate as a blanket performance optimisation, or disable
    // the rewrite to recover JIT without preserving actual timestamp ordering. Follow-up: combine async/JIT
    // residual filtering with ordered latest-by, retaining interval/index pruning and early exits.
    // See "Latest-by rewrite scoped to scalar expiry" in docs/row-expiry-limitations.md for the scope,
    // evidence and follow-up validation matrix.
    //
    // Applies only when the rewrite is provably equivalent:
    //   - the LATEST ON model has no JOIN: with a join, LATEST ON applies to the join output, but the
    //     rewritten form would apply it to the table before the join - a different result when the
    //     join produces more than one row per key;
    //   - the model nests a plain `SELECT * FROM t [WHERE ...]` and nothing else (no projection/rename,
    //     join, aggregation, distinct, window, sampleBy, union, order by, limit, or its own LATEST ON);
    //   - neither the LATEST ON model nor any layer under it declares its own timestamp(...): the direct
    //     read publishes the table's designated timestamp, so a declared one would be dropped;
    //   - LATEST ON is on the table's designated timestamp: the direct read always uses
    //     metadata.getTimestampIndex(), so any other timestamp would give wrong results;
    //   - every PARTITION BY column resolves to a column of the table.
    // Every other query is left unchanged.
    private void pushLatestByToTableModel(@Nullable IQueryModel model, SqlExecutionContext executionContext) {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        if (model.getLatestByType() == IQueryModel.LATEST_BY_NEW
                && model.getLatestBy().size() > 0
                && model.getTableNameExpr() == null
                && model.getJoinModels().size() < 2) {
            final IQueryModel table = findHoistableTableModel(model.getNestedModel());
            final ExpressionNode onTs = model.getTimestamp();
            final ExpressionNode tableWhere = table != null ? table.getWhereClause() : null;
            final ExpressionNode modelWhere = model.getWhereClause();
            if (table != null
                    && table.isScalarExpiryRead()
                    && onTs != null
                    // Skip if the table's WHERE has a qualified column like `x.v`: the rewrite drops the
                    // sub-query that defined `x`, so the prefix no longer resolves and the query fails to
                    // compile. (The LATEST ON model's own WHERE keeps its aliases, so it needs no such check.)
                    && !hasDottedLiteral(tableWhere)
                    // Skip a timestamp(...) the user wrote on the LATEST ON model itself, e.g.
                    // `(SELECT * FROM t) x timestamp(ts2) LATEST ON ts PARTITION BY sym`. parseLatestByNew
                    // overwrites the model's timestamp with the LATEST ON column, so the token here is the
                    // designated one and condition (2) in isHoistValid - which walks the layers below this
                    // model - never sees the override; only this flag still records it. The direct read
                    // publishes the table's designated timestamp, so hoisting would let a SAMPLE BY or a
                    // timestamp join above run on that column while the query asked for ts2. This is the
                    // same shape condition (2) rejects one layer down.
                    && !model.isExplicitTimestamp()
                    && isHoistValid(model.getNestedModel(), table, onTs, model.getLatestBy(), executionContext)) {
                // Move the table read into this model and drop the pass-through SELECT * layer(s) in
                // between: LATEST ON now reads the table directly, keeping the table's designated
                // timestamp, with the same output columns in the same order. The table's WHERE, if any,
                // is ANDed with this model's WHERE.
                model.setTableNameExpr(table.getTableNameExpr());
                model.setTableId(table.getTableId());
                model.setMetadataVersion(table.getMetadataVersion());
                final ExpressionNode combinedWhere = tableWhere == null
                        ? modelWhere
                        : modelWhere == null
                          ? tableWhere
                          : concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, tableWhere, modelWhere);
                model.setWhereClause(combinedWhere);
                // The dropped layers include the one a view expanded into, and this model becomes the one
                // reading the table. Carry the view names up with the table read, so the read still knows
                // it goes through a view: AbstractPartitionFrameCursorFactory.authorizeSelect picks the
                // view branch off viewNameExpr, and view-name collection walks originatingViewNameExpr.
                final ExpressionNode originatingView = findOriginatingViewNameExpr(model.getNestedModel(), table);
                model.setNestedModel(table.getNestedModel());
                model.setSelectModelType(IQueryModel.SELECT_MODEL_NONE);
                model.setOriginatingViewNameExpr(originatingView);
                // setViewNameExpr also pushes the name down into the new nested model, the way the parser
                // does when it expands a view.
                model.setViewNameExpr(table.getViewNameExpr());
            }
        }
        pushLatestByToTableModel(model.getNestedModel(), executionContext);
        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            pushLatestByToTableModel(model.getJoinModels().getQuick(i), executionContext);
        }
        pushLatestByToTableModel(model.getUnionModel(), executionContext);
    }

    // Finds the plain table read nested under a LATEST ON model, reachable only through pass-through
    // SELECT * layers. Returns the `SELECT * FROM t [WHERE ...]` model, or null if any layer in between
    // could change which rows are returned or their order. isHoistValid runs the stricter
    // column-identity and column-count checks, which need the table metadata.
    private IQueryModel findHoistableTableModel(IQueryModel m) {
        while (m != null) {
            if (!m.isOptimisable()
                    || m.getJoinModels().size() > 1
                    || m.getUnionModel() != null
                    || m.getLatestBy().size() > 0
                    || m.getGroupBy().size() > 0
                    || m.getSampleBy() != null
                    || m.getLimitLo() != null
                    || m.getLimitHi() != null
                    || m.getOrderBy().size() > 0
                    || m.hasSharedRefs()) {
                return null;
            }
            final int t = m.getSelectModelType();
            if (t != IQueryModel.SELECT_MODEL_NONE && t != IQueryModel.SELECT_MODEL_CHOOSE) {
                return null;
            }
            if (m.getTableNameExpr() != null) {
                // the plain table read: no explicit projection, a real table (not a function)
                if (m.getTableNameFunction() != null
                        || m.getTableNameExpr().type == FUNCTION
                        || m.getBottomUpColumns().size() != 0) {
                    return null;
                }
                return m;
            }
            // a layer in between: must be a plain projection with no WHERE - a filter here would be
            // lost when the layer is dropped. isHoistValid checks it is a full identity projection.
            if (m.getWhereClause() != null) {
                return null;
            }
            m = m.getNestedModel();
        }
        return null;
    }

    // Returns the view name expression of the outermost layer between `from` (inclusive) and `table`
    // (inclusive) that a view expanded into, or null when no view is involved. Only the expansion root
    // of a view carries originatingViewNameExpr, and the hoist drops the layers in between.
    private ExpressionNode findOriginatingViewNameExpr(IQueryModel from, IQueryModel table) {
        for (IQueryModel m = from; m != null; m = m.getNestedModel()) {
            final ExpressionNode viewNameExpr = m.getOriginatingViewNameExpr();
            if (viewNameExpr != null) {
                return viewNameExpr;
            }
            if (m == table) {
                break;
            }
        }
        return null;
    }

    // True if any column reference in the tree is qualified with a table/alias prefix, like `x.v`
    // (an unquoted '.' in a LITERAL token). A null tree returns false.
    private boolean hasDottedLiteral(ExpressionNode node) {
        sqlNodeStack.clear();
        // pre-order iterative tree traversal
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.type == LITERAL && Chars.indexOfLastUnquoted(node.token, '.') != -1) {
                    return true;
                }
                for (int i = 0, n = node.args.size(); i < n; i++) {
                    sqlNodeStack.add(node.args.getQuick(i));
                }
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                node = node.lhs;
            } else {
                node = sqlNodeStack.poll();
            }
        }
        return false;
    }

    // Opens the table's metadata once and checks the four conditions the rewrite needs:
    //   1) LATEST ON is on the table's designated timestamp. This is checked against the metadata, not
    //      the model's timestamp token: a sub-query can set a different timestamp (e.g.
    //      `(SELECT * FROM t timestamp(ts2))`), which leaves the token as ts2 while the direct table
    //      read still uses the metadata's designated timestamp - rewriting there would break a valid
    //      query;
    //   2) no layer down to the table specifies its own timestamp(...). Such a layer sets a different
    //      timestamp column for all the levels above it. The rewrite reads the table directly, so the
    //      query then uses the timestamp column of the table. This changes the column that a SAMPLE BY
    //      clause or an ASOF JOIN clause uses;
    //   3) every PARTITION BY column resolves to a column of the table, so the direct read can
    //      partition by it;
    //   4) every projection layer between the LATEST ON model and the table exposes exactly the table's
    //      columns, each as a plain un-aliased reference, so dropping those layers cannot change which
    //      columns the query returns.
    // Returns false (no rewrite) if the table or its metadata cannot be resolved.
    private boolean isHoistValid(IQueryModel nested, IQueryModel table, ExpressionNode onTs, ObjList<ExpressionNode> latestBy, SqlExecutionContext executionContext) {
        final ExpressionNode tableNameExpr = table.getTableNameExpr();
        if (tableNameExpr == null) {
            return false;
        }
        final TableToken tableToken = executionContext.getTableTokenIfExists(tableNameExpr.token);
        // Direct latest-by reads of live views use disk only, losing the published in-memory lead.
        if (tableToken == null || tableToken.isLiveView()) {
            return false;
        }
        try (TableMetadata metadata = executionContext.getCairoEngine().getTableMetadata(tableToken)) {
            // (1) LATEST ON must be on the table's designated timestamp (per metadata, not model token)
            final int tsIdx = metadata.getTimestampIndex();
            if (tsIdx < 0 || !Chars.equalsIgnoreCase(onTs.token, metadata.getColumnName(tsIdx))) {
                return false;
            }
            // (2) no layer changes the timestamp column
            for (IQueryModel m = nested; m != null; m = m.getNestedModel()) {
                final ExpressionNode modelTs = m.getTimestamp();
                if (modelTs != null && !Chars.equalsIgnoreCase(modelTs.token, metadata.getColumnName(tsIdx))) {
                    return false;
                }
                if (m == table) {
                    break;
                }
            }
            // (3) every PARTITION BY column resolves to a column of the table
            for (int i = 0, n = latestBy.size(); i < n; i++) {
                final ExpressionNode col = latestBy.getQuick(i);
                if (col.type != ExpressionNode.LITERAL) {
                    return false;
                }
                if (metadata.getColumnIndexQuiet(col.token) < 0) {
                    return false;
                }
            }
            // (4) each projection layer exposes exactly the table's columns, each a plain reference.
            // A layer may list those columns in any order: the code generator builds the factory's
            // metadata from the top-down columns of the model that survives (buildQueryMetadata), so
            // the projected order reaches the result, not the table's storage order.
            final int columnCount = metadata.getColumnCount();
            for (IQueryModel m = nested; m != null && m != table; m = m.getNestedModel()) {
                final ObjList<QueryColumn> cols = m.getBottomUpColumns();
                if (cols.size() != columnCount) {
                    return false;
                }
                for (int i = 0; i < columnCount; i++) {
                    final QueryColumn qc = cols.getQuick(i);
                    final ExpressionNode ast = qc.getAst();
                    if (ast == null
                            || ast.type != ExpressionNode.LITERAL
                            || !Chars.equalsIgnoreCase(qc.getAlias(), ast.token)
                            || metadata.getColumnIndexQuiet(ast.token) < 0) {
                        return false;
                    }
                }
            }
        } catch (CairoException e) {
            return false;
        }
        return true;
    }

    private void collapseStackedChooseModels(@Nullable IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        IQueryModel nested = model.getNestedModel();
        if (
                model.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE
                        && nested != null
                        && nested.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE
                        && nested.getBottomUpColumns().size() <= model.getBottomUpColumns().size()
                        && !nested.hasSharedRefs()
        ) {
            IQueryModel nn = nested.getNestedModel();
            model.mergePartially(nested, queryColumnPool);
            model.setNestedModel(nn);

            // same model, we changed nested
            collapseStackedChooseModels(model);
        } else {
            collapseStackedChooseModels(nested);
        }

        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            collapseStackedChooseModels(model.getJoinModels().getQuick(i));
        }

        collapseStackedChooseModels(model.getUnionModel());
    }

    private void collectModelAlias(IQueryModel parent, int modelIndex, IQueryModel model) throws SqlException {
        final ExpressionNode alias = model.getAlias() != null ? model.getAlias() : model.getTableNameExpr();
        if (parent.addModelAliasIndex(alias, modelIndex)) {
            return;
        }
        // If both models are the same, and we already added the alias to it via a subquery, it's not a duplicate,
        // it's only a duplicate if its being applied to a different model.
        if (parent != model) {
            throw SqlException.position(alias.position).put("Duplicate table or alias: ").put(alias.token);
        }
    }

    /**
     * Walks the expression tree and, for each LITERAL, resolves its positional
     * index in the first UNION branch, then maps it to the alias at the same
     * positional index in the current branch. Populates {@link #tempAliasRewriteMap}
     * (caller must clear it before calling).
     */
    private void collectPositionalAliasRemap(
            ExpressionNode node,
            IQueryModel firstBranch,
            ObjList<QueryColumn> branchCols
    ) {
        if (node == null) {
            return;
        }
        if (node.type == LITERAL) {
            CharSequence token = node.token;
            int dot = Chars.indexOfLastUnquoted(token, '.');
            CharSequence name = dot == -1 ? token : token.subSequence(dot + 1, token.length());
            int pos = firstBranch.getColumnAliasIndex(name);
            if (pos >= 0 && pos < branchCols.size()) {
                CharSequence branchAlias = branchCols.getQuick(pos).getAlias();
                if (!Chars.equalsIgnoreCase(name, branchAlias)) {
                    tempAliasRewriteMap.put(name, branchAlias);
                }
            }
        }
        if (node.paramCount < 3) {
            collectPositionalAliasRemap(node.lhs, firstBranch, branchCols);
            collectPositionalAliasRemap(node.rhs, firstBranch, branchCols);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                collectPositionalAliasRemap(node.args.getQuick(i), firstBranch, branchCols);
            }
        }
    }

    /**
     * Collects all literal (column reference) aliases from an expression tree.
     * This is used to determine which columns from inner window models are
     * actually referenced by outer models, for pass-through optimization.
     */
    private void collectReferencedAliases(ExpressionNode node, LowerCaseCharSequenceHashSet aliases) {
        if (node == null) {
            return;
        }
        if (node.type == LITERAL) {
            aliases.add(node.token);
            return;
        }
        // Traverse children
        if (node.paramCount < 3) {
            collectReferencedAliases(node.lhs, aliases);
            collectReferencedAliases(node.rhs, aliases);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                collectReferencedAliases(node.args.getQuick(i), aliases);
            }
        }
    }

    /**
     * Collects all literal (column reference) aliases from a query column.
     * For window columns, this also traverses the PARTITION BY, ORDER BY,
     * and frame bound expressions in addition to the function AST.
     */
    private void collectReferencedAliasesFromColumn(QueryColumn col, LowerCaseCharSequenceHashSet aliases) {
        collectReferencedAliases(col.getAst(), aliases);
        if (col.isWindowExpression()) {
            WindowExpression wc = (WindowExpression) col;
            // Traverse partitionBy expressions
            ObjList<ExpressionNode> partitionBy = wc.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                collectReferencedAliases(partitionBy.getQuick(i), aliases);
            }
            // Traverse orderBy expressions
            ObjList<ExpressionNode> orderBy = wc.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                collectReferencedAliases(orderBy.getQuick(i), aliases);
            }
            // Traverse frame bound expressions
            collectReferencedAliases(wc.getRowsLoExpr(), aliases);
            collectReferencedAliases(wc.getRowsHiExpr(), aliases);
        }
    }

    // Adds the columns of the model the expression reads to the top-down columns of the model. In kept-whole mode, a
    // column it adds serves the outputs of the view the column being emitted serves. A column the model has already
    // gets them, and so do the columns it reads in turn, as the projection of the model is emitted to its nested
    // model, see addSameModelReaderOrigins().
    private void collectSameModelProjectionColumns(ExpressionNode node, IQueryModel model) {
        if (node == null) {
            return;
        }

        if (node.type == LITERAL) {
            final QueryColumn dep = model.getAliasToColumnMap().get(node.token);
            IQueryModel nested = model.getNestedModel();
            if (dep != null && (nested == null || !nested.getAliasToColumnMap().contains(node.token)) && model.isTopDownNameMissing(node.token) && tempCharSequenceHashSet.add(node.token)) {
                collectSameModelProjectionColumns(dep.getAst(), model);
                model.addTopDownColumn(dep, node.token);
                recordKeptWholeOrigins(model, node.token, keptWholeEmittedOrigins);
            }
            return;
        }

        if (node.paramCount < 3) {
            collectSameModelProjectionColumns(node.lhs, model);
            collectSameModelProjectionColumns(node.rhs, model);
        } else {
            for (int i = 0, k = node.paramCount; i < k; i++) {
                collectSameModelProjectionColumns(node.args.getQuick(i), model);
            }
        }
    }

    // Collects the outputs of the view a read that names one of them alone gives the join model at index of
    // projectionJoinHolder no column of the projection emitKeptWholeProjection() emits, so that its plan computes
    // every column of the SELECT list of the join model. Such a read gets a column of the projection, one that serves
    // the output or one every read needs, and none of those reaches the join model. A projection that gives the join
    // model no column, or one every read needs, leaves it to the other columns of the plan.
    private void collectWithholdingOutputs(int joinIndex, int columnCount, IntHashSet outputs) {
        keptWholeNeededBy.clear();
        keptWholeNeededOrigins.clear();
        keptWholeServedBy.clear();
        keptWholeServedOrigins.clear();
        boolean hasColumnEveryReadNeeds = false;
        boolean isReached = false;
        for (int i = 0; i < columnCount; i++) {
            final IntHashSet origins = keptWholeColumnOrigins.getQuick(i);
            final boolean isReaching = keptWholeColumnJoins.getQuick(i).contains(joinIndex);
            if (origins == null) {
                if (isReaching) {
                    return;
                }
                hasColumnEveryReadNeeds = true;
            } else {
                // The columns of a projection share the sets of outputs they serve, see recordKeptWholeOrigins(), so
                // each set is added once, which keeps the work in proportion to the columns plus the outputs. Past
                // the limit of the work, this collects no output, and emitKeptWholeProjection() keeps the join model
                // whole all the same.
                if (keptWholeServedOrigins.add(origins)) {
                    if (!takeKeptWholeWork(origins.size())) {
                        return;
                    }
                    keptWholeServedBy.addAll(origins);
                }
                if (isReaching) {
                    if (keptWholeNeededOrigins.add(origins)) {
                        if (!takeKeptWholeWork(origins.size())) {
                            return;
                        }
                        keptWholeNeededBy.addAll(origins);
                    }
                    isReached = true;
                }
            }
        }
        if (!isReached || !takeKeptWholeWork(hasColumnEveryReadNeeds ? keptWholeOutputCount : keptWholeServedBy.size())) {
            return;
        }
        if (hasColumnEveryReadNeeds) {
            for (int output = 0; output < keptWholeOutputCount; output++) {
                if (!keptWholeNeededBy.contains(output)) {
                    outputs.add(output);
                }
            }
        } else {
            for (int i = 0, n = keptWholeServedBy.size(); i < n; i++) {
                final int output = keptWholeServedBy.get(i);
                if (!keptWholeNeededBy.contains(output)) {
                    outputs.add(output);
                }
            }
        }
    }

    private boolean columnExistsInJoinTree(IQueryModel model, CharSequence columnName) {
        if (model == null) {
            return false;
        }
        try {
            return columnExistsInJoinTree0(model, columnName, tempJoinTreeColumnModels);
        } finally {
            tempJoinTreeColumnModels.clear();
        }
    }

    private boolean columnExistsInJoinTree0(IQueryModel model, CharSequence columnName, ObjHashSet<IQueryModel> visited) {
        if (model == null || !visited.add(model)) {
            return false;
        }
        if (!model.getAliasToColumnMap().excludes(columnName)) {
            return true;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            if (columnExistsInJoinTree0(joinModels.getQuick(i), columnName, visited)) {
                return true;
            }
        }
        return false;
    }

    // Compare two expression trees while accounting for table prefixes.
    // GROUP BY may have prefixes (e.g., "t.qty", "h.offset") that SELECT doesn't have ("qty", "offset").
    // Uses stack-based iteration to avoid deep recursion.
    private boolean compareExpressionsWithTablePrefixes(ExpressionNode groupByNode, ExpressionNode selectNode) {
        if (groupByNode == null && selectNode == null) {
            return true;
        }
        if (groupByNode == null || selectNode == null) {
            return false;
        }

        sqlNodeStack.clear();
        sqlNodeStack2.clear();
        sqlNodeStack.push(groupByNode);
        sqlNodeStack2.push(selectNode);

        while (!sqlNodeStack.isEmpty()) {
            ExpressionNode gNode = sqlNodeStack.poll();
            ExpressionNode sNode = sqlNodeStack2.poll();
            assert sNode != null;

            if (gNode.type != sNode.type) {
                return false;
            }

            // For LITERAL nodes, compare tokens accounting for table prefixes
            if (gNode.type == LITERAL) {
                if (Chars.equalsIgnoreCase(gNode.token, sNode.token)) {
                    continue;
                }
                // Check if GROUP BY has a table prefix that SELECT doesn't have
                int dotPos = Chars.indexOfLastUnquoted(gNode.token, '.');
                if (dotPos >= 0) {
                    CharSequence suffix = gNode.token.subSequence(dotPos + 1, gNode.token.length());
                    if (Chars.equalsIgnoreCase(suffix, sNode.token)) {
                        continue;
                    }
                }
                // Check if SELECT has a table prefix that GROUP BY doesn't have
                dotPos = Chars.indexOfLastUnquoted(sNode.token, '.');
                if (dotPos >= 0) {
                    CharSequence suffix = sNode.token.subSequence(dotPos + 1, sNode.token.length());
                    if (Chars.equalsIgnoreCase(suffix, gNode.token)) {
                        continue;
                    }
                }
                return false;
            }

            // For other node types, compare tokens case-insensitively for FUNCTION, exactly otherwise
            boolean tokensMatch = gNode.type == FUNCTION
                    ? Chars.equalsIgnoreCase(gNode.token, sNode.token)
                    : Chars.equals(gNode.token, sNode.token);
            if (!tokensMatch) {
                return false;
            }

            // Compare children - check for null symmetry before pushing
            int argsSize = gNode.args.size();
            if (argsSize != sNode.args.size()) {
                return false;
            }
            if (argsSize < 3) {
                // Check lhs
                if ((gNode.lhs == null) != (sNode.lhs == null)) {
                    return false;
                }
                if (gNode.lhs != null) {
                    sqlNodeStack.push(gNode.lhs);
                    sqlNodeStack2.push(sNode.lhs);
                }
                // Check rhs
                if ((gNode.rhs == null) != (sNode.rhs == null)) {
                    return false;
                }
                if (gNode.rhs != null) {
                    sqlNodeStack.push(gNode.rhs);
                    sqlNodeStack2.push(sNode.rhs);
                }
            } else {
                for (int i = 0; i < argsSize; i++) {
                    ExpressionNode gArg = gNode.args.getQuick(i);
                    ExpressionNode sArg = sNode.args.getQuick(i);
                    if ((gArg == null) != (sArg == null)) {
                        return false;
                    }
                    if (gArg != null) {
                        sqlNodeStack.push(gArg);
                        sqlNodeStack2.push(sArg);
                    }
                }
            }
        }
        return true;
    }

    private void constrainJoinsAfterReorderedNullingJoins(IQueryModel parent) throws SqlException {
        final ObjList<IQueryModel> joinModels = parent.getJoinModels();
        tempIntHashSet.clear();
        // A later INNER, CROSS, RIGHT or FULL OUTER join consumes the non-equi outer join's output,
        // whatever its own ON clause references, so it must execute after the outer join.
        // doReorderTables appends the context-free CROSS_RIGHT/CROSS_FULL after every model it can
        // order, so without this edge the later join runs first and the outer join NULL-extends its
        // rows instead of letting the later join drop or multiply them. LEFT OUTER, ASOF and LT joins
        // keep every master row either way and stay unconstrained, as does SPLICE.
        for (int boundaryIndex = 1, n = joinModels.size(); boundaryIndex < n; boundaryIndex++) {
            final int joinType = joinModels.getQuick(boundaryIndex).getJoinType();
            if (joinType != IQueryModel.JOIN_CROSS_RIGHT && joinType != IQueryModel.JOIN_CROSS_FULL) {
                continue;
            }
            boolean isChecked = false;
            for (int laterIndex = boundaryIndex + 1; laterIndex < n; laterIndex++) {
                if (!isNullingJoinConsumer(joinModels.getQuick(laterIndex))) {
                    continue;
                }
                // An ON clause that references a later model needs that model joined first, and
                // the outer join then NULL-extends it by design; keep such a join's current order.
                if (!isChecked) {
                    if (isForwardReferencingOuterJoin(parent, boundaryIndex)) {
                        break;
                    }
                    isChecked = true;
                }
                recordNullingJoinPrefix(parent, boundaryIndex);
                // Record the edge without applying it: reorderTables applies it after clause
                // stealing, so a CROSS consumer can still take over a join key from a later model.
                tempIntList.add(boundaryIndex);
                tempIntList.add(laterIndex);
            }
        }

        for (int i = 0, n = tempExprs.size(); i < n; i++) {
            final int sourceIndex = tempIntList.getQuick(2 * i);
            final int originIndex = tempIntList.getQuick(2 * i + 1);
            for (int boundaryIndex = 1; boundaryIndex < originIndex; boundaryIndex++) {
                final IQueryModel boundaryModel = joinModels.getQuick(boundaryIndex);
                final int joinType = boundaryModel.getJoinType();
                if (joinType != IQueryModel.JOIN_CROSS_RIGHT && joinType != IQueryModel.JOIN_CROSS_FULL) {
                    continue;
                }

                // Keep every prefix model before the boundary, regardless of which model the
                // later INNER-ON predicate references.
                recordNullingJoinPrefix(parent, boundaryIndex);

                // When the source belongs to the prefix, the boundary must execute before the
                // logical INNER origin so assignFilters keeps the gate at that origin. When the
                // source follows the boundary, only keep the source after it; source pushdown is
                // then safe because it cannot alter the outer join's already-established match set.
                final int constrainedIndex = sourceIndex <= boundaryIndex ? originIndex : sourceIndex;
                recordOrderingConstraint(parent, boundaryIndex, constrainedIndex);
            }
        }
    }

    /**
     * Checks if the expression contains disallowed functions for timestamp offset pushdown.
     * Disallowed functions:
     * - now(), sysdate (time functions)
     * - dateadd that doesn't reference the timestamp column
     */
    private boolean containsDisallowedFunction(ExpressionNode node, CharSequence timestampColumn) {
        if (node == null) {
            return false;
        }

        if (node.type == FUNCTION) {
            // Check for time functions like now(), sysdate
            if (isTimeFunctionKeyword(node.token)) {
                return true;
            }
            // Check for dateadd that doesn't reference the timestamp
            if (SqlKeywords.isDateaddKeyword(node.token)) {
                if (!isDateaddWithTimestamp(node, timestampColumn)) {
                    return true;
                }
            }
        }

        // Check children
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (containsDisallowedFunction(node.args.getQuick(i), timestampColumn)) {
                return true;
            }
        }
        if (containsDisallowedFunction(node.lhs, timestampColumn)) {
            return true;
        }
        return containsDisallowedFunction(node.rhs, timestampColumn);
    }

    private void copyColumnTypesFromMetadata(IQueryModel model, TableRecordMetadata m) {
        for (int i = 0, k = m.getColumnCount(); i < k; i++) {
            model.addUpdateTableColumnMetadata(m.getColumnType(i), m.getColumnName(i));
        }
    }

    private void copyColumnsFromMetadata(IQueryModel model, RecordMetadata m) throws SqlException {
        // column names are not allowed to have a dot
        for (int i = 0, k = m.getColumnCount(); i < k; i++) {
            CharSequence columnName = createColumnAlias(m.getColumnName(i), model, false);
            QueryColumn column = queryColumnPool.next().of(
                    columnName,
                    expressionNodePool.next().of(
                            LITERAL,
                            columnName,
                            0,
                            0
                    ),
                    true,
                    m.getColumnType(i)
            );
            model.addField(column);
        }

        // validate explicitly defined timestamp, if it exists
        ExpressionNode timestamp = model.getTimestamp();
        if (timestamp == null) {
            if (m.getTimestampIndex() != -1) {
                model.setTimestamp(expressionNodePool.next().of(LITERAL, m.getColumnName(m.getTimestampIndex()), 0, 0));
            }
        } else {
            int index = m.getColumnIndexQuiet(timestamp.token);
            if (index == -1) {
                throw SqlException.invalidColumn(timestamp.position, timestamp.token);
            } else if (!ColumnType.isTimestamp(m.getColumnType(index))) {
                throw SqlException.$(timestamp.position, "not a TIMESTAMP");
            }
        }
    }

    private void copyTableScan(IQueryModel from, IQueryModel to) {
        to.setTableNameExpr(from.getTableNameExpr());
        to.setMetadataVersion(from.getMetadataVersion());
        to.setModelType(from.getModelType());
        to.setTimestamp(from.getTimestamp());
        to.setWhereClause(from.getWhereClause());
        to.copyColumnsFrom(from, queryColumnPool, expressionNodePool);
    }

    private CharSequence createColumnAlias(CharSequence name, IQueryModel model, boolean nonLiteral) {
        return SqlUtil.createColumnAlias(
                characterStore,
                name,
                Chars.indexOfLastUnquoted(name, '.'),
                model.getAliasToColumnMap(),
                model.getAliasSequenceMap(),
                nonLiteral
        );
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

    private CharSequence createColumnAlias(ExpressionNode node, IQueryModel model) {
        return SqlUtil.createColumnAlias(
                characterStore,
                node.token,
                Chars.indexOfLastUnquoted(node.token, '.'),
                model.getAliasToColumnMap(),
                model.getAliasSequenceMap(),
                false
        );
    }

    // use only if input is a column literal!
    private QueryColumn createGroupByColumn(
            CharSequence columnAlias,
            ExpressionNode columnAst,
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel groupByModel
    ) throws SqlException {
        // add duplicate column names only to group-by model
        // taking into account that column is pre-aliased, e.g.
        // "col, col" will look like "col, col col1"

        LowerCaseCharSequenceObjHashMap<CharSequence> translatingAliasMap = translatingModel.getColumnNameToAliasMap();
        int index = translatingAliasMap.keyIndex(columnAst.token);
        if (index < 0) {
            // column is already being referenced by translating model
            final CharSequence translatedColumnName = translatingAliasMap.valueAtQuick(index);
            final CharSequence innerAlias = createColumnAlias(columnAlias, groupByModel);
            final QueryColumn translatedColumn = nextColumn(innerAlias, translatedColumnName);
            innerVirtualModel.addBottomUpColumn(columnAst.position, translatedColumn, true);
            groupByModel.addBottomUpColumn(translatedColumn);
            return translatedColumn;
        } else {
            final CharSequence alias = createColumnAlias(columnAlias, translatingModel);
            addColumnToTranslatingModel(
                    queryColumnPool.next().of(alias, columnAst),
                    translatingModel,
                    innerVirtualModel,
                    baseModel
            );

            final QueryColumn translatedColumn = nextColumn(alias);
            groupByModel.addBottomUpColumn(translatedColumn);
            return translatedColumn;
        }
    }

    /**
     * Creates dependencies via implied columns, typically timestamp.
     * Dependencies like that are not explicitly expressed in SQL query and
     * therefore are not created by analyzing "where" clause.
     * <p>
     * Explicit dependencies however are required for table ordering.
     *
     * @param parent the parent model
     */
    private void createImpliedDependencies(IQueryModel parent) {
        ObjList<IQueryModel> models = parent.getJoinModels();
        JoinContext jc;
        for (int i = 0, n = models.size(); i < n; i++) {
            IQueryModel m = models.getQuick(i);
            if (joinsRequiringTimestamp[m.getJoinType()]) {
                linkDependencies(parent, 0, i);
                if (m.getJoinContext() == null) {
                    m.setContext(jc = contextPool.next());
                    jc.parents.add(0);
                    jc.slaveIndex = i;
                }
            }
        }
    }

    // order hash is used to determine redundant order when parsing window function definition
    private void createOrderHash(IQueryModel model) {
        if (!model.isOptimisable()) {
            return;
        }
        LowerCaseCharSequenceIntHashMap hash = model.getOrderHash();
        hash.clear();

        final ObjList<ExpressionNode> orderBy = model.getOrderBy();
        final int n = orderBy.size();

        if (n > 0) {
            final IntList orderByDirection = model.getOrderByDirection();
            for (int i = 0; i < n; i++) {
                // if a column appears multiple times in the ORDER BY clause, then we use only the first occurrence.
                // why? consider this clause: ORDER BY A DESC, A ASC. In this case we want to order to be "A DESC" only.
                // why? "A ASC" is a lower in priority, and it's applicable if and only if the items within first clause
                // are equal. but if the items are already equal then there is no point in ordering by the same column again.
                // unconditional put() would be a bug as a lower priority ordering would replace ordering with a higher priority.
                hash.putIfAbsent(orderBy.getQuick(i).token, orderByDirection.getQuick(i));
            }
        }

        final IQueryModel nestedModel = model.getNestedModel();
        if (nestedModel != null) {
            createOrderHash(nestedModel);
        }

        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, z = joinModels.size(); i < z; i++) {
            createOrderHash(joinModels.getQuick(i));
        }

        final IQueryModel union = model.getUnionModel();
        if (union != null) {
            createOrderHash(union);
        }
    }

    // add the existing group by column to outer and distinct models
    private boolean createSelectColumn(
            CharSequence alias,
            boolean includeIntoWildcard,
            boolean isGenerated,
            CharSequence columnName,
            IQueryModel groupByModel,
            IQueryModel outerModel,
            IQueryModel distinctModel
    ) throws SqlException {
        QueryColumn groupByColumn = groupByModel.getAliasToColumnMap().get(columnName);
        QueryColumn outerColumn = nextColumn(alias, groupByColumn.getAlias(), includeIntoWildcard);
        outerColumn.setGenerated(isGenerated);
        outerColumn = ensureAliasUniqueness(outerModel, outerColumn);
        outerModel.addBottomUpColumn(outerColumn);

        boolean sameAlias = Chars.equalsIgnoreCase(groupByColumn.getAlias(), outerColumn.getAlias());
        if (distinctModel != null) {
            if (sameAlias) {
                distinctModel.addBottomUpColumn(outerColumn);
            } else { // we've to use alias from the outer model
                QueryColumn distinctColumn = nextColumn(outerColumn.getAlias());
                distinctColumn.setGenerated(isGenerated);
                distinctColumn = ensureAliasUniqueness(distinctModel, distinctColumn);
                distinctModel.addBottomUpColumn(distinctColumn);
            }
        }

        return sameAlias;
    }

    private void createSelectColumn(
            CharSequence columnName,
            ExpressionNode columnAst,
            boolean isGroupBy,
            boolean includeIntoWildcard,
            boolean isGenerated,
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel windowModel,
            IQueryModel groupByModel,
            IQueryModel outerVirtualModel,
            IQueryModel distinctModel
    ) throws SqlException {
        // add duplicate column names only to group-by model
        // taking into account that column is pre-aliased, e.g.
        // "col, col" will look like "col, col col1"

        CharSequence translatedColumnName = translatingModel.getColumnNameToAliasMap().get(columnAst.token);
        if (translatedColumnName == null && baseModel != null && baseModel.getJoinModels().size() == 1) {
            // Single base model: an earlier qualified emit stripped the prefix, so retry under
            // the stripped key to reuse it. Restrict to a bare projection (output name == column
            // name) where reuse is identity-preserving; a distinct alias ("x AS y", or a lateral
            // correlation marker __qdb_outer_ref__N_col) must stay its own column.
            final int dot = Chars.indexOfLastUnquoted(columnAst.token, '.');
            if (dot != -1 && Chars.equalsIgnoreCase(columnName, columnAst.token, dot + 1, columnAst.token.length())) {
                translatedColumnName = translatingModel.getColumnNameToAliasMap()
                        .get(columnAst.token, dot + 1, columnAst.token.length());
            }
        }
        if (translatedColumnName != null) {
            // the column is already being referenced by the translating model
            final CharSequence groupByColumnName = groupByModel.getColumnNameToAliasMap().get(translatedColumnName);
            final QueryColumn translatedColumn;
            final QueryColumn outerColumn;
            if (isGroupBy && groupByColumnName != null) {
                // there is already a key referencing the column in the group-by model;
                // to minimize the number of group-by keys, we simply refer to the key in the outer models
                translatedColumn = nextColumn(columnName, groupByColumnName, includeIntoWildcard);
                translatedColumn.setGenerated(isGenerated);
                outerColumn = translatedColumn;
            } else {
                // no key in the group-by model;
                // create an alias and add it to the inner models
                final CharSequence innerAlias = createColumnAlias(columnName, groupByModel);
                translatedColumn = nextColumn(innerAlias, translatedColumnName, includeIntoWildcard);
                translatedColumn.setGenerated(isGenerated);
                innerVirtualModel.addBottomUpColumn(columnAst.position, translatedColumn, true);
                groupByModel.addBottomUpColumn(translatedColumn);
                windowModel.addBottomUpColumn(translatedColumn);
                // The group-by exposes innerAlias for this column, not translatedColumnName,
                // so when columnName != translatedColumnName the outer reference must use
                // innerAlias or codegen fails to resolve the token. The SAMPLE BY wrapper
                // (isGroupBy=false) deliberately keeps translatedColumnName.
                outerColumn = isGroupBy
                        ? nextColumn(columnName, innerAlias, includeIntoWildcard)
                        : translatedColumn;
                outerColumn.setGenerated(isGenerated);
            }

            // expose the column in the outer models
            outerVirtualModel.addBottomUpColumn(outerColumn);
            if (distinctModel != null) {
                distinctModel.addBottomUpColumn(outerColumn);
            }
        } else {
            // the column is not referenced by the translating model
            final CharSequence innerAlias;
            if (groupByModel.getAliasToColumnMap().contains(columnName)) {
                // the column is not yet translated, but another column is referenced via the same name
                innerAlias = createColumnAlias(columnName, groupByModel);
            } else {
                innerAlias = createColumnAlias(columnName, translatingModel);
            }
            QueryColumn translatingColumn = queryColumnPool.next().of(innerAlias, columnAst, includeIntoWildcard);
            translatingColumn.setGenerated(isGenerated);
            addColumnToTranslatingModel(
                    translatingColumn,
                    translatingModel,
                    innerVirtualModel,
                    baseModel
            );

            // create column that references inner alias we just created
            final QueryColumn translatedColumn = nextColumn(innerAlias, includeIntoWildcard, columnAst.position);
            translatedColumn.setGenerated(isGenerated);
            innerVirtualModel.addBottomUpColumn(translatedColumn);
            groupByModel.addBottomUpColumn(translatedColumn);
            windowModel.addBottomUpColumn(translatedColumn);

            // expose the column in the outer models
            translatedColumn.setIncludeIntoWildcard(includeIntoWildcard);
            outerVirtualModel.addBottomUpColumn(translatedColumn);
            if (distinctModel != null) {
                distinctModel.addBottomUpColumn(translatedColumn);
            }
        }
    }

    private void createSelectColumnsForWildcard(
            QueryColumn qc,
            boolean hasJoins,
            boolean isGroupBy,
            boolean hasEmptyGroupingSet,
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerModel,
            IQueryModel windowModel,
            IQueryModel groupByModel,
            IQueryModel outerModel,
            IQueryModel distinctModel
    ) throws SqlException {
        // this could be a wildcard, such as '*' or 'a.*'
        int dot = Chars.indexOfLastUnquoted(qc.getAst().token, '.');
        if (dot > -1) {
            int index = baseModel.getModelAliasIndex(qc.getAst().token, 0, dot);
            if (index == -1) {
                throw SqlException.$(qc.getAst().position, "invalid table alias");
            }

            // we are targeting a single table
            createSelectColumnsForWildcard0(
                    baseModel.getJoinModels().getQuick(index),
                    hasJoins,
                    isGroupBy,
                    wildcardPosition(qc.getAst()),
                    hasEmptyGroupingSet,
                    translatingModel,
                    innerModel,
                    windowModel,
                    groupByModel,
                    outerModel,
                    distinctModel
            );
        } else {
            ObjList<IQueryModel> models = baseModel.getJoinModels();
            // For standalone UNNEST, skip the synthetic base model
            // (long_sequence) so SELECT * only returns unnest columns.
            boolean hasStandaloneUnnest = false;
            for (int j = 1, z = models.size(); j < z; j++) {
                if (models.getQuick(j).isStandaloneUnnest()) {
                    hasStandaloneUnnest = true;
                    break;
                }
            }
            for (int j = 0, z = models.size(); j < z; j++) {
                if (j == 0 && hasStandaloneUnnest) {
                    continue;
                }
                createSelectColumnsForWildcard0(
                        models.getQuick(j),
                        hasJoins,
                        isGroupBy,
                        qc.getAst().position,
                        hasEmptyGroupingSet,
                        translatingModel,
                        innerModel,
                        windowModel,
                        groupByModel,
                        outerModel,
                        distinctModel
                );
            }
        }
    }

    private void createSelectColumnsForWildcard0(
            IQueryModel srcModel,
            boolean hasJoins,
            boolean isGroupBy,
            int wildcardPosition,
            boolean hasEmptyGroupingSet,
            IQueryModel translatingModel,
            IQueryModel innerModel,
            IQueryModel windowModel,
            IQueryModel groupByModel,
            IQueryModel outerModel,
            IQueryModel distinctModel
    ) throws SqlException {
        final ObjList<CharSequence> columnNames = srcModel.getWildcardColumnNames();
        for (int j = 0, z = columnNames.size(); j < z; j++) {
            CharSequence name = columnNames.getQuick(j);
            // this is a check to see if a column has to be added to a wildcard list
            QueryColumn qc = srcModel.getAliasToColumnMap().get(name);
            if (qc.isIncludeIntoWildcard()) {
                if (hasEmptyGroupingSet && isGroupBy && !groupByModel.getAliasToColumnMap().contains(name)) {
                    throw SqlException.$(wildcardPosition, "column must appear in GROUP BY clause or aggregate function");
                }
                CharSequence token;
                if (hasJoins) {
                    CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
                    characterStoreEntry.put(srcModel.getName());
                    characterStoreEntry.put('.');
                    characterStoreEntry.put(name);
                    token = characterStoreEntry.toImmutable();
                } else {
                    token = name;
                }
                createSelectColumn(
                        name,
                        nextLiteral(token, wildcardPosition),
                        isGroupBy,
                        true, // already filtered by isIncludeIntoWildcard() check above
                        qc.isGenerated(),
                        null, // do not validate
                        translatingModel,
                        innerModel,
                        windowModel,
                        groupByModel,
                        outerModel,
                        distinctModel
                );
            }
        }
    }

    private ExpressionNode createToUtcCall(ExpressionNode value, ExpressionNode timezone) {
        ExpressionNode call = expressionNodePool.next();
        call.token = ToUTCTimestampFunctionFactory.NAME;
        call.type = FUNCTION;
        call.paramCount = 2;
        call.position = value.position;
        call.rhs = timezone;
        call.lhs = value;
        return call;
    }

    @NotNull
    private IQueryModel createWrapperModel(IQueryModel model) {
        // these are early stages of model processing
        // to create the outer query, we will need a pair of models
        IQueryModel _model = queryModelPool.next();
        IQueryModel _nested = queryModelPool.next();

        // nest them
        _model.setNestedModel(_nested);
        _nested.setNestedModel(model);

        _model.setModelPosition(model.getModelPosition());
        _nested.setModelPosition(model.getModelPosition());

        // bubble up the union model, so that wrapper models are
        // subject to set operations
        IQueryModel unionModel = model.getUnionModel();
        model.setUnionModel(null);
        _model.setUnionModel(unionModel);
        return _model;
    }

    /**
     * True when the criteria's AND-spine contains a plain cross-table equality (column = column,
     * two different tables, no functions or nulls) whose higher table index equals {@code joinIndex}:
     * the condition under which analyseEquals builds a join context FOR THIS join, so
     * homogenizeCrossJoins leaves its RIGHT/FULL OUTER type alone. The higher-index test mirrors
     * analyseEquals: a barrier join keeps its equi context only when the equality's slave index (the
     * higher of the two) is the join's own model index. An ON clause that forward-references a later
     * table, or references only earlier tables, builds no context, so the join still homogenizes to
     * a CROSS variant and NULL-extends. Runs before processJoinConditions on the raw criteria.
     */
    private boolean criteriaHasCrossTableEquality(IQueryModel parent, ExpressionNode criteria, int joinIndex) throws SqlException {
        sqlNodeStack.clear();
        ExpressionNode n = criteria;
        while (n != null || !sqlNodeStack.isEmpty()) {
            if (n == null) {
                n = sqlNodeStack.poll();
                continue;
            }
            switch (joinOps.get(n.token)) {
                case JOIN_OP_AND:
                    if (n.rhs != null) {
                        sqlNodeStack.push(n.rhs);
                    }
                    n = n.lhs;
                    break;
                case JOIN_OP_EQUAL:
                    traverseNamesAndIndices(parent, n);
                    if (literalCollector.functionCount == 0
                            && literalCollector.nullCount == 0
                            && literalCollectorAIndexes.size() == 1
                            && literalCollectorBIndexes.size() == 1
                            && literalCollectorAIndexes.get(0) != literalCollectorBIndexes.get(0)
                            && Math.max(literalCollectorAIndexes.get(0), literalCollectorBIndexes.get(0)) == joinIndex) {
                        return true;
                    }
                    n = null;
                    break;
                default:
                    n = null;
                    break;
            }
        }
        return false;
    }

    /**
     * Re-derives transitive equality filters after a {@code column = constant} predicate has been
     * pushed down into a nested join sub-query (for example, a view that encapsulates the joins).
     * <p>
     * {@link #addTransitiveFilters(IQueryModel, SqlExecutionContext)} normally runs during {@link #optimiseJoins}, but at
     * that point the predicate still sits on the outer model and the nested join's WHERE clause is
     * empty, so the slave-side filter is never derived. When the same predicate is written directly
     * on the join model (no enclosing view), the derivation happens and the slave scan becomes a
     * keyed lookup; this method restores that behavior for the pushed-down case.
     * <p>
     * Only a constant pinned to the parent side of an equi-join propagates to the slave (mirroring
     * {@link #addTransitiveFilters(IQueryModel, SqlExecutionContext)}). Its boundary safety is
     * checked when the derived filter reaches its target.
     */
    private void deriveTransitiveFiltersFromPushedPredicate(
            IQueryModel nested,
            ExpressionNode node,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        // transitivity of equals applies only to a single "column = constant" equality, and only a
        // join sub-query has equi-join keys to propagate the constant across
        if (nested.getJoinModels().size() < 2 || joinOps.get(node.token) != JOIN_OP_EQUAL) {
            return;
        }
        traverseNamesAndIndices(nested, node);
        if (literalCollector.nullCount > 0
                || (literalCollector.functionCount > 0
                && hasUnsupportedFunctionOrOperationInEquals(
                node,
                literalCollectorAIndexes.size(),
                literalCollectorBIndexes.size()
        ))) {
            return;
        }

        final int aSize = literalCollectorAIndexes.size();
        final int bSize = literalCollectorBIndexes.size();
        final CharSequence name;
        final int index;
        final ExpressionNode constNode;
        if (aSize == 1 && bSize == 0) {
            // column = constant
            name = literalCollectorANames.getQuick(0);
            index = literalCollectorAIndexes.get(0);
            constNode = node.rhs;
        } else if (aSize == 0 && bSize == 1) {
            // constant = column
            name = literalCollectorBNames.getQuick(0);
            index = literalCollectorBIndexes.get(0);
            constNode = node.lhs;
        } else {
            return;
        }

        // the table pinned by the constant must not itself be outer/asof joined, mirroring the guard
        // in analyseEquals()
        if (joinBarriers.contains(nested.getJoinModels().getQuick(index).getJoinType())) {
            return;
        }
        // the enclosing model's join pass may have left const-map entries behind; reset the maps
        // so addTransitiveFilters sees exactly this pushed predicate. No clean-up clear is needed
        // afterwards: every reader resets the maps before use (this method here, optimiseJoins at
        // the top of its join-processing block).
        clearConstNameMaps();
        registerTransitiveFilterFact(
                name,
                index,
                constNode,
                -1,
                node.token
        );
        precomputeNullingJoinAnchors(nested);
        addTransitiveFilters(nested, sqlExecutionContext);
    }

    /**
     * Detects if there are any duplicate aggregate expressions in the column list.
     * Uses hash-based detection for O(n) average complexity instead of O(n^2) pairwise comparison.
     * tempIntList stores interleaved (hash, columnIndex) pairs for all aggregate expressions.
     */
    private boolean detectDuplicateAggregates(ObjList<QueryColumn> columns) {
        final int n = columns.size();
        if (n < 2) {
            return false;
        }

        // First pass: collect hashes and column indices for non-window aggregate expressions
        // Store as interleaved pairs: [hash0, colIdx0, hash1, colIdx1, ...]
        tempIntList.clear();
        for (int i = 0; i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                continue;
            }
            ExpressionNode ast = qc.getAst();
            if (ast.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(ast.token)) {
                tempIntList.add(ExpressionNode.deepHashCode(ast));
                tempIntList.add(i);
            }
        }

        int count = tempIntList.size() / 2; // number of aggregates
        if (count < 2) {
            return false;
        }

        // Second pass: check for duplicate hashes
        tempIntHashSet.clear();
        for (int i = 0; i < count; i++) {
            int hash = tempIntList.getQuick(i * 2);
            if (tempIntHashSet.contains(hash)) {
                // Hash collision - verify with exact comparison against previous aggregates with same hash
                int colIdx = tempIntList.getQuick(i * 2 + 1);
                ExpressionNode ast = columns.getQuick(colIdx).getAst();
                for (int j = 0; j < i; j++) {
                    if (tempIntList.getQuick(j * 2) == hash) {
                        int prevColIdx = tempIntList.getQuick(j * 2 + 1);
                        if (compareNodesExact(ast, columns.getQuick(prevColIdx).getAst())) {
                            return true;
                        }
                    }
                }
            }
            tempIntHashSet.add(hash);
        }
        return false;
    }

    /**
     * Detects if the model's timestamp column is derived from a dateadd expression
     * on the nested model's timestamp. If so, stores the offset information on the model
     * for use during predicate pushdown.
     *
     * @param parent the parent model to detect and annotate
     * @param nested the nested model
     * @throws SqlException if the offset value exceeds the allowed range for dateadd
     */
    private void detectTimestampOffset(IQueryModel parent, IQueryModel nested) throws SqlException {
        ExpressionNode modelTimestamp = parent.getTimestamp();
        if (modelTimestamp == null) {
            return;
        }

        // First try parent's column map (for cases where parent defines the column)
        QueryColumn tsColumn = parent.getAliasToColumnMap().get(modelTimestamp.token);
        ExpressionNode ast = tsColumn != null ? tsColumn.getAst() : null;

        // Track where we found the dateadd definition - that's where we need to set offset
        IQueryModel modelToAnnotate = parent;

        // If parent just passes through the column, look at nested model's column map
        // This handles: SELECT * FROM (SELECT dateadd(...) as ts FROM ...) timestamp(ts)
        // where the outer select-choose just references 'ts' but doesn't define it
        if (ast == null || ast.type == LITERAL) {
            // The timestamp column is defined in the nested model
            tsColumn = nested.getAliasToColumnMap().get(modelTimestamp.token);
            if (tsColumn == null) {
                return;
            }
            ast = tsColumn.getAst();
            // Set offset on nested model since that's where dateadd is defined
            // The NonLiteralException will be thrown when pushing FROM nested
            modelToAnnotate = nested;
        }

        // Check nested model for its timestamp to validate dateadd argument
        // Traverse down through nested models to find one with timestamp info
        IQueryModel timestampSourceModel = nested.getNestedModel();
        if (timestampSourceModel == null) {
            timestampSourceModel = nested;
        }
        // Keep traversing until we find a model with timestamp info
        while (timestampSourceModel != null && lacksTimestampInfo(timestampSourceModel)) {
            timestampSourceModel = timestampSourceModel.getNestedModel();
        }
        if (timestampSourceModel == null) {
            return;
        }

        if (!isDateaddTimestampExpression(ast, timestampSourceModel)) {
            return;
        }

        // Extract offset info (args are reversed: [timestamp, stride, unit])
        ObjList<ExpressionNode> args = ast.args;
        ExpressionNode unitArg = args.getQuick(2);
        ExpressionNode strideArg = args.getQuick(1);
        ExpressionNode timestampArg = args.getQuick(0);

        // Parse the unit character
        char unit = parseUnitCharacter(unitArg.token);
        if (unit == 0) {
            return;  // Invalid unit format
        }

        try {
            long stride = extractInvertedConstantLong(strideArg);

            // Validate that offset fits in int range.
            // The offset must match dateadd's signature: dateadd(char, int, timestamp).
            // See TimestampAddFunctionFactory for the function definition.
            long inverseOffset = -stride;
            if (inverseOffset < Integer.MIN_VALUE || inverseOffset > Integer.MAX_VALUE) {
                throw SqlException.position(strideArg.position)
                        .put("timestamp offset value ")
                        .put(inverseOffset)
                        .put(" exceeds maximum allowed range for dateadd function (must be between ")
                        .put(Integer.MIN_VALUE)
                        .put(" and ")
                        .put(Integer.MAX_VALUE)
                        .put(")");
            }

            // Store INVERSE offset (negate stride) for pushdown.
            // When timestamp = dateadd('h', -1, original), pushing predicate needs +1h offset.
            modelToAnnotate.setTimestampOffsetUnit(unit);
            modelToAnnotate.setTimestampOffsetValue((int) inverseOffset);
            modelToAnnotate.setTimestampSourceColumn(timestampArg.token);
            // Store the alias name so predicates can be matched
            modelToAnnotate.setTimestampOffsetAlias(modelTimestamp.token);

            // Find and store the column index for the timestamp column
            ObjList<QueryColumn> columns = modelToAnnotate.getColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                QueryColumn col = columns.getQuick(i);
                if (Chars.equalsIgnoreCase(col.getAlias(), modelTimestamp.token)) {
                    modelToAnnotate.setTimestampColumnIndex(i);
                    break;
                }
            }
        } catch (NumericException e) {
            // Cannot parse stride, don't set offset
        }
    }

    /**
     * Recursively walks the model tree and detects dateadd patterns on timestamp columns.
     * For virtual models that have a dateadd expression on the nested model's timestamp,
     * this sets the timestampColumnIndex so SqlCodeGenerator can use it as the virtual model's timestamp.
     * This enables the timestamp(ts) clause to be optional when using dateadd on the designated timestamp.
     *
     * @throws SqlException if a dateadd offset exceeds the allowed int range
     */
    private void detectTimestampOffsetsRecursive(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        // Process joins first
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            detectTimestampOffsetsRecursive(joinModels.getQuick(i));
        }

        // Process union models
        detectTimestampOffsetsRecursive(model.getUnionModel());

        // Process nested model
        IQueryModel nested = model.getNestedModel();
        detectTimestampOffsetsRecursive(nested);

        // Now process this model - only for virtual models
        if (model.getSelectModelType() != IQueryModel.SELECT_MODEL_VIRTUAL) {
            return;
        }

        // Skip if timestamp column index is already set
        if (model.getTimestampColumnIndex() >= 0) {
            return;
        }

        // Skip if no nested model
        if (nested == null) {
            return;
        }

        // Skip if nested model doesn't preserve row ordering
        int nestedType = nested.getSelectModelType();
        switch (nestedType) {
            case IQueryModel.SELECT_MODEL_GROUP_BY, IQueryModel.SELECT_MODEL_DISTINCT,
                 IQueryModel.SELECT_MODEL_WINDOW -> {
                return;
            }
        }

        // Find the source of the timestamp - traverse down through nested models
        // We look for a model that has either:
        // 1. A designated timestamp (getTimestamp() != null)
        // 2. A timestampColumnIndex set (from a previous dateadd detection)
        // 3. A timestampOffsetAlias set
        IQueryModel timestampSourceModel = nested.getNestedModel();
        if (timestampSourceModel == null) {
            timestampSourceModel = nested;
        }
        // Keep traversing until we find a model with timestamp info
        while (timestampSourceModel != null && lacksTimestampInfo(timestampSourceModel)) {
            timestampSourceModel = timestampSourceModel.getNestedModel();
        }

        // If no timestamp info found, we can't detect offset
        if (timestampSourceModel == null) {
            return;
        }

        // Get the source timestamp column name
        CharSequence sourceTimestampName = null;
        if (timestampSourceModel.getTimestamp() != null) {
            sourceTimestampName = timestampSourceModel.getTimestamp().token;
        } else if (timestampSourceModel.getTimestampOffsetAlias() != null) {
            sourceTimestampName = timestampSourceModel.getTimestampOffsetAlias();
        }

        // Look for a column that is dateadd on the nested timestamp
        ObjList<QueryColumn> columns = model.getBottomUpColumns();

        // First, check if the original timestamp column is in the projection as a literal.
        // If so, skip ts_offset detection - the original timestamp should be the designated one.
        if (sourceTimestampName != null) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                QueryColumn col = columns.getQuick(i);
                ExpressionNode ast = col.getAst();
                if (ast != null && ast.type == LITERAL && isLiteralTimestampReference(ast, nested, sourceTimestampName)) {
                    // Original timestamp is in projection - it takes precedence over dateadd columns
                    return;
                }
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn col = columns.getQuick(i);
            ExpressionNode ast = col.getAst();

            if (isDateaddTimestampExpression(ast, timestampSourceModel)) {
                // Found a dateadd on the timestamp - set this as the timestamp column
                model.setTimestampColumnIndex(i);

                // Also set the offset info for predicate pushdown
                ObjList<ExpressionNode> args = ast.args;
                ExpressionNode unitArg = args.getQuick(2);
                ExpressionNode strideArg = args.getQuick(1);
                ExpressionNode timestampArg = args.getQuick(0);

                // Parse the unit character
                char unit = parseUnitCharacter(unitArg.token);
                if (unit == 0) {
                    break;  // Invalid unit format, just use index without offset
                }

                try {
                    long stride = extractInvertedConstantLong(strideArg);

                    // Validate that offset fits in int range.
                    // The offset must match dateadd's signature: dateadd(char, int, timestamp).
                    // See TimestampAddFunctionFactory for the function definition.
                    long inverseOffset = -stride;
                    if (inverseOffset < Integer.MIN_VALUE || inverseOffset > Integer.MAX_VALUE) {
                        throw SqlException.position(strideArg.position)
                                .put("timestamp offset value ")
                                .put(inverseOffset)
                                .put(" exceeds maximum allowed range for dateadd function (must be between ")
                                .put(Integer.MIN_VALUE)
                                .put(" and ")
                                .put(Integer.MAX_VALUE)
                                .put(")");
                    }

                    // Store INVERSE offset (negate stride) for pushdown
                    model.setTimestampOffsetUnit(unit);
                    model.setTimestampOffsetValue((int) inverseOffset);
                    model.setTimestampSourceColumn(timestampArg.token);
                    model.setTimestampOffsetAlias(col.getAlias());
                } catch (NumericException e) {
                    // Cannot parse stride, just set the index without offset info
                }
                break; // Only handle first dateadd column
            }
        }
    }

    private int doReorderTables(IQueryModel parent, IntList ordered) {
        tempCrossIndexes.clear();
        ordered.clear();
        this.orderingStack.clear();
        ObjList<IQueryModel> joinModels = parent.getJoinModels();

        int cost = 0;

        for (int i = 0, n = joinModels.size(); i < n; i++) {
            IQueryModel q = joinModels.getQuick(i);
            if (q.getJoinContext() == null || q.getJoinContext().parents.size() == 0) {
                if (q.getDependencies().size() > 0) {
                    orderingStack.add(i);
                } else {
                    tempCrossIndexes.add(i);
                }
            } else {
                q.getJoinContext().inCount = q.getJoinContext().parents.size();
            }
        }

        while (orderingStack.notEmpty()) {
            // remove a node n from orderingStack
            int index = orderingStack.poll();

            ordered.add(index);

            IQueryModel m = joinModels.getQuick(index);

            if (m.getJoinType() == IQueryModel.JOIN_CROSS) {
                cost += 10;
            } else {
                cost += 5;
            }

            IntHashSet dependencies = m.getDependencies();

            //for each node m with an-edge e from n to m do
            for (int i = 0, k = dependencies.size(); i < k; i++) {
                int depIndex = dependencies.get(i);
                JoinContext jc = joinModels.getQuick(depIndex).getJoinContext();
                if (jc != null && --jc.inCount == 0) {
                    orderingStack.add(depIndex);
                }
            }
        }

        //Check to see if all edges are removed
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            IQueryModel m = joinModels.getQuick(i);
            if (m.getJoinContext() != null && m.getJoinContext().inCount > 0) {
                return Integer.MAX_VALUE;
            }
        }

        // add pure crosses at the end of ordered table list
        for (int i = 0, n = tempCrossIndexes.size(); i < n; i++) {
            ordered.add(tempCrossIndexes.getQuick(i));
        }

        return cost;
    }

    private ExpressionNode doReplaceLiteral(
            @Transient ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            boolean addColumnToInnerVirtualModel,
            boolean windowCall,
            boolean preserveQualifiedNames
    ) throws SqlException {
        if (windowCall) {
            assert innerVirtualModel != null;
            ExpressionNode n = doReplaceLiteral0(node, translatingModel, innerVirtualModel, baseModel, false, false);
            LowerCaseCharSequenceObjHashMap<CharSequence> columnNameToAliasMap = innerVirtualModel.getColumnNameToAliasMap();
            int index = columnNameToAliasMap.keyIndex(n.token);
            if (index > -1) {
                // Column not yet referenced by inner model - validate and add it
                ExpressionNode resolvedColumnAst = validateWindowColumnReference(node, n.token, translatingModel, innerVirtualModel, baseModel);
                CharSequence alias = createColumnAlias(n.token, innerVirtualModel);
                ExpressionNode columnAst = resolvedColumnAst != null
                        ? ExpressionNode.deepClone(expressionNodePool, resolvedColumnAst)
                        : n;
                QueryColumn column = queryColumnPool.next().of(alias, columnAst);
                innerVirtualModel.addBottomUpColumn(column);
                if (alias != n.token) {
                    translatingModel.addBottomUpColumnIfNotExists(column);
                    return nextLiteral(alias);
                } else {
                    return n;
                }
            } else {
                // Column already referenced - return existing alias. When the projection selects the column
                // under another name, the alias names the column only in the inner virtual model; below it,
                // the name may be missing or name another column. Remember the translating model name too,
                // in case rewriteSelectClause0() cancels the inner virtual model.
                final ExpressionNode aliasLiteral = nextLiteral(columnNameToAliasMap.valueAt(index), node.position);
                if (!Chars.equalsIgnoreCase(aliasLiteral.token, n.token)) {
                    innerAliasWindowLiterals.add(aliasLiteral);
                    innerAliasWindowLiteralNames.add(n.token);
                }
                return aliasLiteral;
            }
        }
        return doReplaceLiteral0(node, translatingModel, innerVirtualModel, baseModel, addColumnToInnerVirtualModel, preserveQualifiedNames);
    }

    private ExpressionNode doReplaceLiteral0(
            ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            boolean addColumnToInnerVirtualModel,
            boolean preserveQualifiedNames
    ) throws SqlException {
        final LowerCaseCharSequenceObjHashMap<CharSequence> map = translatingModel.getColumnNameToAliasMap();
        int index = map.keyIndex(node.token);
        final CharSequence alias;
        if (index > -1) {
            // there is a possibility that column references join the table, but in a different way
            // for example. main column could be tab1.y and the "missing" one just "y"
            // which is the same thing.
            // To disambiguate this situation we need to go over all join tables and see if the
            // column matches any of join tables unambiguously.

            final int joinCount = baseModel.getJoinModels().size();
            if (joinCount > 1) {
                boolean found = false;
                final StringSink sink = Misc.getThreadLocalSink();
                for (int i = 0; i < joinCount; i++) {
                    final IQueryModel jm = baseModel.getJoinModels().getQuick(i);
                    if (jm.getAliasToColumnMap().keyIndex(node.token) < 0) {
                        if (found) {
                            throw SqlException.ambiguousColumn(node.position, node.token);
                        }
                        if (jm.getAlias() != null) {
                            sink.put(jm.getAlias().token);
                        } else {
                            sink.put(jm.getTableName());
                        }

                        sink.put('.');
                        sink.put(node.token);

                        if ((index = map.keyIndex(sink)) < 0) {
                            found = true;
                        }
                    }
                }

                if (found) {
                    if (preserveQualifiedNames) {
                        return node;
                    }
                    return nextLiteral(map.valueAtQuick(index), node.position);
                }
            } else {
                // Single base model: addColumnToTranslatingModel stripped the table
                // prefix, so a previously registered column must still resolve when
                // the literal arrives qualified.
                final int dot = Chars.indexOfLastUnquoted(node.token, '.');
                if (dot != -1) {
                    final CharSequence stripped = node.token.subSequence(dot + 1, node.token.length());
                    final int strippedIdx = map.keyIndex(stripped);
                    if (strippedIdx < 0) {
                        if (preserveQualifiedNames) {
                            return node;
                        }
                        return nextLiteral(map.valueAtQuick(strippedIdx), node.position);
                    }
                }
            }

            // also search the virtual model and do not register the literal with the
            // translating model if this is a projection only reference.
            if (columnNotExistsInJoinModels(baseModel, node.token) && innerVirtualModel != null && innerVirtualModel.getAliasToColumnMap().contains(node.token)) {
                return node;
            }

            // this is the first time we've seen this column and must create alias
            alias = createColumnAlias(node, translatingModel);
            QueryColumn column = queryColumnPool.next().of(alias, node);
            // add column to both models
            addColumnToTranslatingModel(column, translatingModel, innerVirtualModel, baseModel);
            if (addColumnToInnerVirtualModel) {
                assert innerVirtualModel != null;
                ExpressionNode innerToken = expressionNodePool.next().of(LITERAL, alias, node.precedence, node.position);
                QueryColumn innerColumn = queryColumnPool.next().of(alias, innerToken);
                innerVirtualModel.addBottomUpColumn(innerColumn);
            }
        } else {
            // It might be the case that we previously added the column to
            // the translating model, but not to the inner one.
            alias = map.valueAtQuick(index);
            if (addColumnToInnerVirtualModel && innerVirtualModel.getAliasToColumnMap().excludes(alias)) {
                innerVirtualModel.addBottomUpColumn(nextColumn(alias), true);
            }
        }
        if (preserveQualifiedNames) {
            return node;
        }
        return nextLiteral(alias, node.position);
    }

    private void doRewriteOrderByPositionForUnionModels(IQueryModel model, IQueryModel parent, IQueryModel next) throws SqlException {
        final int columnCount = model.getBottomUpColumns().size();
        while (next != null) {
            if (next.getBottomUpColumns().size() != columnCount) {
                throw SqlException.$(next.getModelPosition(), "queries have different number of columns");
            }
            rewriteOrderByPosition(next);
            parent.setUnionModel(next);
            parent = next;
            next = next.getUnionModel();
        }
    }

    /**
     * Copies orderByAdvice and removes table prefixes.
     *
     * @return prefix-less advice
     */
    private ObjList<ExpressionNode> duplicateAdviceAndTakeSuffix() {
        int d;
        CharSequence token;
        ExpressionNode node;
        ObjList<ExpressionNode> advice = new ObjList<>();
        for (int j = 0, m = orderByAdvice.size(); j < m; j++) {
            node = orderByAdvice.getQuick(j);
            token = node.token;
            d = Chars.indexOfLastUnquoted(token, '.');
            advice.add(expressionNodePool.next().of(node.type, token.subSequence(d + 1, token.length()), node.precedence, node.position));
        }
        return advice;
    }

    private void emitAggregatesAndLiterals(
            @Transient ExpressionNode node,
            IQueryModel groupByModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases
    ) throws SqlException {
        sqlNodeStack.clear();
        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        ExpressionNode n = replaceIfAggregateOrLiteral(
                                node.rhs,
                                groupByModel,
                                translatingModel,
                                innerVirtualModel,
                                baseModel,
                                groupByNodes,
                                groupByAliases
                        );
                        if (node.rhs == n) {
                            sqlNodeStack.push(node.rhs);
                        } else {
                            node.rhs = n;
                        }
                    }

                    ExpressionNode n = replaceIfAggregateOrLiteral(
                            node.lhs,
                            groupByModel,
                            translatingModel,
                            innerVirtualModel,
                            baseModel,
                            groupByNodes,
                            groupByAliases
                    );
                    if (n == node.lhs) {
                        node = node.lhs;
                    } else {
                        node.lhs = n;
                        node = null;
                    }
                } else {
                    for (int i = 0, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        ExpressionNode n = replaceIfAggregateOrLiteral(
                                e,
                                groupByModel,
                                translatingModel,
                                innerVirtualModel,
                                baseModel,
                                groupByNodes,
                                groupByAliases
                        );
                        if (e == n) {
                            sqlNodeStack.push(e);
                        } else {
                            node.args.setQuick(i, n);
                        }
                    }
                    node = sqlNodeStack.poll();
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private void emitColumnLiteralsTopDown(ObjList<QueryColumn> columns, IQueryModel target) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            emitColumnLiteralsTopDown(columns.getQuick(i), target);
        }
    }

    private void emitColumnLiteralsTopDown(QueryColumn qc, IQueryModel target) {
        emitLiteralsTopDown(qc.getAst(), target);
        if (qc.isWindowExpression()) {
            final WindowExpression ac = (WindowExpression) qc;
            emitLiteralsTopDown(ac.getPartitionBy(), target);
            emitLiteralsTopDown(ac.getOrderBy(), target);
        }
    }

    // This method will create CROSS-join models in the "baseModel" for all unique cursor
    // function it finds on the node. The "translatingModel" is used to ensure uniqueness
    private void emitCursors(
            @Transient ExpressionNode node,
            IQueryModel cursorModel,
            @Nullable IQueryModel innerVirtualModel,
            IQueryModel translatingModel,
            IQueryModel baseModel,
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.rhs != null) {
                    final ExpressionNode n = replaceIfCursor(
                            node.rhs,
                            cursorModel,
                            innerVirtualModel,
                            translatingModel,
                            baseModel,
                            sqlExecutionContext,
                            sqlParserCallback
                    );
                    if (node.rhs == n) {
                        sqlNodeStack.push(node.rhs);
                    } else {
                        node.rhs = n;
                    }
                }

                final ExpressionNode n = replaceIfCursor(
                        node.lhs,
                        cursorModel,
                        innerVirtualModel,
                        translatingModel,
                        baseModel,
                        sqlExecutionContext,
                        sqlParserCallback
                );
                if (n == node.lhs) {
                    node = node.lhs;
                } else {
                    node.lhs = n;
                    node = null;
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    // Emits the projection of a model to its nested model while the columns of a read of a view propagate in
    // kept-whole mode, see setSubQueryKeptWhole(). A read of the view that names only outputs whose columns do not
    // need a sub-query only the projection gives columns, see SqlUtil.isProjectionFedSubQuery(), gives that
    // sub-query no column of the projection, and its plan computes every column of the sub-query. So the projection
    // gives no column to such a sub-query when some read leaves it without one, and to every other join model the
    // columns the outputs need, as the reads of the view do. Each column carries the outputs it serves to the columns
    // it reaches, see recordKeptWholeOrigins().
    private void emitKeptWholeProjection(IQueryModel model, IQueryModel nested) {
        final ObjList<QueryColumn> columns = model.getColumns();
        final int columnCount = columns.size();
        final boolean isOutputLayer = keptWholeOutputLayers.contains(model);
        if (columnCount == 0 && !isOutputLayer) {
            passKeptWholeOriginsToNested(model, nested);
        }
        keptWholeColumnOrigins.clear();
        for (int i = 0; i < columnCount; i++) {
            final QueryColumn column = columns.getQuick(i);
            final IntHashSet origins;
            if (isOutputLayer) {
                origins = keptWholeOutputOrigins(model, column);
            } else if (isGroupingKey(model, column)) {
                // A read that gives the model no column keeps every column of it, so every read computes its keys,
                // see retainGroupByKeysAsTopDownColumns().
                origins = null;
            } else {
                origins = recordedKeptWholeOrigins(model, column.getAlias());
            }
            keptWholeColumnOrigins.add(origins);
        }
        addSameModelReaderOrigins(model, nested, columns, columnCount);
        keptWholeWithheldJoins.clear();
        projectionJoinHolder = nested;
        try {
            final ObjList<IQueryModel> joinModels = nested.getJoinModels();
            final int joinCount = joinModels.size();
            boolean hasProjectionFedSubQuery = false;
            for (int j = 0; j < joinCount && !hasProjectionFedSubQuery; j++) {
                hasProjectionFedSubQuery = SqlUtil.isProjectionFedSubQuery(nested, j);
            }
            if (hasProjectionFedSubQuery) {
                // a dry run collects the join models each column reaches, see isWithheldFromProjection()
                keptWholeColumnJoins.clear();
                isKeptWholeDryRun = true;
                try {
                    for (int i = 0; i < columnCount; i++) {
                        keptWholeColumnJoins.add(nextKeptWholeSet());
                        emitColumnLiteralsTopDown(columns.getQuick(i), nested);
                    }
                } finally {
                    isKeptWholeDryRun = false;
                }
                for (int j = 0; j < joinCount; j++) {
                    if (SqlUtil.isProjectionFedSubQuery(nested, j)) {
                        final IntHashSet outputs = nextKeptWholeSet();
                        collectWithholdingOutputs(j, columnCount, outputs);
                        if (outputs.size() > 0) {
                            keptWholeWithheldJoins.add(j);
                            recordWithheldJoinOrigins(joinModels.getQuick(j), outputs);
                        } else if (isKeptWholeWorkExhausted()) {
                            // Past the limit of the work, a column may serve every output in place of the ones it
                            // serves, see takeKeptWholeWork(), so the propagation cannot tell whether some read leaves
                            // the join model without columns. The plan of a read that keeps the join model whole
                            // computes every column of it, the columns any read of it scans and more, so the
                            // projection withholds it all the same.
                            keptWholeWithheldJoins.add(j);
                        }
                    }
                }
            }
            for (int i = 0; i < columnCount; i++) {
                keptWholeEmittedOrigins = keptWholeColumnOrigins.getQuick(i);
                emitColumnLiteralsTopDown(columns.getQuick(i), nested);
            }
        } finally {
            keptWholeEmittedOrigins = null;
            projectionJoinHolder = null;
        }
    }

    // warning: this method replaces literal with aliases (changes the node) unless preserveQualifiedNames is true
    private void emitLiterals(
            @Transient ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            boolean addColumnToInnerVirtualModel,
            boolean windowCall,
            boolean preserveQualifiedNames
    ) throws SqlException {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        ExpressionNode n = replaceLiteral(
                                node.rhs,
                                translatingModel,
                                innerVirtualModel,
                                baseModel,
                                addColumnToInnerVirtualModel,
                                windowCall,
                                preserveQualifiedNames
                        );
                        if (node.rhs == n) {
                            sqlNodeStack.push(node.rhs);
                        } else {
                            node.rhs = n;
                        }
                    }

                    ExpressionNode n = replaceLiteral(
                            node.lhs,
                            translatingModel,
                            innerVirtualModel,
                            baseModel,
                            addColumnToInnerVirtualModel,
                            windowCall,
                            preserveQualifiedNames
                    );
                    if (n == node.lhs) {
                        node = node.lhs;
                    } else {
                        node.lhs = n;
                        node = null;
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        ExpressionNode n = replaceLiteral(
                                e,
                                translatingModel,
                                innerVirtualModel,
                                baseModel,
                                addColumnToInnerVirtualModel,
                                windowCall,
                                preserveQualifiedNames
                        );
                        if (e == n) {
                            sqlNodeStack.push(e);
                        } else {
                            node.args.setQuick(i, n);
                        }
                    }

                    ExpressionNode e = node.args.getQuick(0);
                    ExpressionNode n = replaceLiteral(
                            e,
                            translatingModel,
                            innerVirtualModel,
                            baseModel,
                            addColumnToInnerVirtualModel,
                            windowCall,
                            preserveQualifiedNames
                    );
                    if (e == n) {
                        node = e;
                    } else {
                        node.args.setQuick(0, n);
                        node = null;
                    }
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private void emitLiteralsTopDown(@Transient ExpressionNode node, IQueryModel model) {
        emitLiteralsTopDown(node, model, null);
    }

    // Emits the literals of the expression to the model as top-down columns. Given a projection, the expression is the
    // WHERE clause of the projection and the model is its nested model, and a literal that names an output of the
    // projection is not emitted, see propagateTopDownColumns0().
    private void emitLiteralsTopDown(@Transient ExpressionNode node, IQueryModel model, @Nullable IQueryModel projection) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        addTopDownColumn(node, model, projection);

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        addTopDownColumn(node.rhs, model, projection);
                        sqlNodeStack.push(node.rhs);
                    }

                    if (node.lhs != null) {
                        addTopDownColumn(node.lhs, model, projection);
                    }
                    node = node.lhs;
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        addTopDownColumn(e, model, projection);
                        sqlNodeStack.push(e);
                    }

                    final ExpressionNode e = node.args.getQuick(0);
                    addTopDownColumn(e, model, projection);
                    node = e;
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private void emitLiteralsTopDown(ObjList<ExpressionNode> list, IQueryModel nested) {
        for (int i = 0, m = list.size(); i < m; i++) {
            emitLiteralsTopDown(list.getQuick(i), nested);
        }
    }

    private void emitWindowFunctions(
            @Transient ExpressionNode node,
            IQueryModel windowModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        // Use sqlNodeStack2 (not sqlNodeStack) because replaceIfWindowFunction
        // calls emitLiterals which clears and reuses sqlNodeStack for its own traversal.
        sqlNodeStack2.clear();
        while (!sqlNodeStack2.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        ExpressionNode n = replaceWindowFunctionOrLiteral(
                                node.rhs,
                                windowModel,
                                translatingModel,
                                innerVirtualModel,
                                baseModel
                        );
                        if (node.rhs == n) {
                            sqlNodeStack2.push(node.rhs);
                        } else {
                            node.rhs = n;
                        }
                    }

                    ExpressionNode n = replaceWindowFunctionOrLiteral(
                            node.lhs,
                            windowModel,
                            translatingModel,
                            innerVirtualModel,
                            baseModel
                    );
                    if (n == node.lhs) {
                        node = node.lhs;
                    } else {
                        node.lhs = n;
                        node = null;
                    }
                } else {
                    for (int i = 0, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        ExpressionNode n = replaceWindowFunctionOrLiteral(
                                e,
                                windowModel,
                                translatingModel,
                                innerVirtualModel,
                                baseModel
                        );
                        if (e == n) {
                            sqlNodeStack2.push(e);
                        } else {
                            node.args.setQuick(i, n);
                        }
                    }
                    node = sqlNodeStack2.poll();
                }
            } else {
                node = sqlNodeStack2.poll();
            }
        }
    }

    // Ends the propagation of the columns of a query in kept-whole mode that startKeptWholePropagation() started, as it
    // completes or fails: drops its state, and the memory of its containers and of the sets of its pools, see
    // releaseKeptWholeMemory().
    private void endKeptWholePropagation() {
        isSubQueryKeptWhole = false;
        isKeptWholeDryRun = false;
        keptWholeWork = 0;
        keptWholeEmittedOrigins = null;
        keptWholeNeededBy = null;
        keptWholeOutputCount = 0;
        keptWholeServedBy = null;
        projectionJoinHolder = null;
        releaseKeptWholeMemory();
    }

    private QueryColumn ensureAliasUniqueness(IQueryModel model, QueryColumn qc) {
        CharSequence alias = createColumnAlias(qc.getAlias(), model);
        if (alias != qc.getAlias()) {
            QueryColumn renamed = queryColumnPool.next().of(
                    alias,
                    qc.getAst(),
                    qc.isIncludeIntoWildcard(),
                    qc.getColumnType()
            );
            renamed.setGenerated(qc.isGenerated());
            renamed.setGroupingArgKeyPositions(qc.getGroupingArgKeyPositions());
            qc = renamed;
        }
        return qc;
    }

    private void enumerateColumns(IQueryModel model, TableRecordMetadata metadata) throws SqlException {
        final long boundMetadataVersion = metadata.getMetadataVersion();
        // If the parser chose an EXPIRE ROWS keep-filter for this table from a metadata version that a racing
        // policy change has already moved past, the reader here opens the newer version and that filter is
        // stale. Reject the compile so it re-parses against the current policy. (The policy epoch counter can
        // read the same value before and after the change, so it cannot catch this; the metadata version can.)
        // The map is empty unless a policy change is running alongside this compile, so the size() check keeps
        // the normal cost at zero.
        if (pendingExpiryReadVersions != null && pendingExpiryReadVersions.size() > 0) {
            final long parsedMetadataVersion = pendingExpiryReadVersions.get(metadata.getTableId());
            if (parsedMetadataVersion != -1 && parsedMetadataVersion != boundMetadataVersion) {
                throw ExpiryPolicyVersionChangedException.INSTANCE;
            }
        }
        model.setMetadataVersion(boundMetadataVersion);
        model.setTableId(metadata.getTableId());
        copyColumnsFromMetadata(model, metadata);
        if (model.isUpdate()) {
            copyColumnTypesFromMetadata(model, metadata);
        }
    }

    private void enumerateTableColumns(IQueryModel model, SqlExecutionContext executionContext, SqlParserCallback sqlParserCallback) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        final ObjList<IQueryModel> jm = model.getJoinModels();

        // we have plain tables and possibly joins
        // a deal with _this_ model first, it will always be the first element in the join model list
        if (model.getJoinType() == JOIN_UNNEST) {
            enumerateUnnestColumns(model);
        } else {
            final ExpressionNode tableNameExpr = model.getTableNameExpr();
            if (tableNameExpr != null || model.getSelectModelType() == IQueryModel.SELECT_MODEL_SHOW) {
                if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_SHOW || (tableNameExpr != null && tableNameExpr.type == FUNCTION)) {
                    parseFunctionAndEnumerateColumns(model, executionContext, sqlParserCallback);
                } else {
                    openReaderAndEnumerateColumns(executionContext, model, sqlParserCallback);
                }
            } else {
                final IQueryModel nested = model.getNestedModel();
                if (nested != null) {
                    enumerateTableColumns(nested, executionContext, sqlParserCallback);
                    if (model.isUpdate()) {
                        model.copyUpdateTableMetadata(nested);
                    }
                }
            }
        }
        for (int i = 1, n = jm.size(); i < n; i++) {
            enumerateTableColumns(jm.getQuick(i), executionContext, sqlParserCallback);
        }

        if (model.getUnionModel() != null) {
            enumerateTableColumns(model.getUnionModel(), executionContext, sqlParserCallback);
        }
    }

    private void enumerateUnnestColumns(IQueryModel model) {
        ObjList<ExpressionNode> unnestExprs = model.getUnnestExpressions();
        ObjList<CharSequence> aliases = model.getUnnestColumnAliases();
        int exprCount = unnestExprs.size();
        int totalOutputCols = model.getUnnestOutputColumnCount();
        int totalColumns = totalOutputCols + (model.isUnnestOrdinality() ? 1 : 0);

        // aliasIdx tracks position across trailing column aliases,
        // which apply sequentially across all output columns from all sources
        int aliasIdx = 0;
        for (int i = 0; i < exprCount; i++) {
            if (model.isUnnestJsonSource(i)) {
                // JSON source: one column per COLUMNS declaration
                ObjList<CharSequence> jsonColNames =
                        model.getUnnestJsonColumnNames().getQuick(i);
                for (int j = 0, jn = jsonColNames.size(); j < jn; j++) {
                    CharSequence columnName;
                    if (aliasIdx < aliases.size()) {
                        columnName = aliases.getQuick(aliasIdx);
                    } else {
                        columnName = jsonColNames.getQuick(j);
                    }
                    columnName = createColumnAlias(columnName, model, false);
                    QueryColumn column = queryColumnPool.next().of(
                            columnName,
                            expressionNodePool.next().of(
                                    LITERAL, columnName, 0, 0
                            ),
                            true
                    );
                    model.addField(column);
                    aliasIdx++;
                }
            } else {
                // Array source: one column
                CharSequence columnName;
                if (aliasIdx < aliases.size()) {
                    columnName = aliases.getQuick(aliasIdx);
                } else if (totalOutputCols == 1) {
                    columnName = "value";
                } else {
                    columnName = "value" + (aliasIdx + 1);
                }
                columnName = createColumnAlias(columnName, model, false);
                QueryColumn column = queryColumnPool.next().of(
                        columnName,
                        expressionNodePool.next().of(
                                LITERAL, columnName, 0, 0
                        ),
                        true
                );
                model.addField(column);
                aliasIdx++;
            }
        }

        if (model.isUnnestOrdinality()) {
            CharSequence ordColName;
            if (aliases.size() == totalColumns) {
                ordColName = aliases.getQuick(totalOutputCols);
            } else {
                ordColName = "ordinality";
            }
            ordColName = createColumnAlias(ordColName, model, false);
            QueryColumn column = queryColumnPool.next().of(
                    ordColName,
                    expressionNodePool.next().of(LITERAL, ordColName, 0, 0),
                    true
            );
            model.addField(column);
        }
    }

    private void eraseColumnPrefixInWhereClauses(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            IQueryModel m = joinModels.getQuick(i);
            ExpressionNode where = m.getWhereClause();

            // join models can have "where" clause
            // although in context of SQL where is executed after joins, this model
            // always localises "where" to a single table and therefore "where" is
            // applied before join. Please see post-join-where for filters that are
            // executed in line with standard SQL behaviour.

            if (where != null) {
                if (where.type == LITERAL) {
                    m.setWhereClause(columnPrefixEraser.rewrite(where));
                } else {
                    traversalAlgo.traverse(where, columnPrefixEraser);
                }
            }

            IQueryModel nested = m.getNestedModel();
            if (nested != null) {
                eraseColumnPrefixInWhereClauses(nested);
            }

            nested = m.getUnionModel();
            if (nested != null) {
                eraseColumnPrefixInWhereClauses(nested);
            }
        }
    }

    /**
     * Checks if the given AST node contains nested window functions in its arguments,
     * and if so, extracts them to a new inner window model. The AST is modified in-place
     * to replace nested window functions with literal references.
     *
     * @param ast               The expression node to check and potentially modify
     * @param translatingModel  Model for literal propagation
     * @param innerVirtualModel Virtual model for intermediate calculations
     * @param baseModel         Original table model
     * @param depth             Current nesting depth (for limiting recursion)
     */
    private void extractAndRegisterNestedWindowFunctions(
            ExpressionNode ast,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            int depth
    ) throws SqlException {
        if (depth > MAX_WINDOW_FUNCTION_NESTING_DEPTH) {
            throw SqlException.$(ast.position, "too many levels of nested window functions [max=")
                    .put(MAX_WINDOW_FUNCTION_NESTING_DEPTH).put(']');
        }

        // Check if arguments contain nested window functions
        boolean hasNestedWindows = false;
        if (ast.paramCount < 3) {
            hasNestedWindows = checkForChildWindowFunctions(sqlNodeStack, ast.lhs) || checkForChildWindowFunctions(sqlNodeStack, ast.rhs);
        } else {
            for (int i = 0, k = ast.paramCount; i < k && !hasNestedWindows; i++) {
                hasNestedWindows = checkForChildWindowFunctions(sqlNodeStack, ast.args.getQuick(i));
            }
        }

        if (!hasNestedWindows) {
            return;
        }

        // Create an inner window model for nested window functions
        IQueryModel innerWindowModel = queryModelPool.next();
        innerWindowModel.setSelectModelType(IQueryModel.SELECT_MODEL_WINDOW);

        // Extract nested window functions from arguments (modifies AST in-place)
        if (ast.paramCount < 3) {
            if (ast.lhs != null) {
                ast.lhs = extractNestedWindowFunctions(ast.lhs, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth);
            }
            if (ast.rhs != null) {
                ast.rhs = extractNestedWindowFunctions(ast.rhs, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth);
            }
        } else {
            for (int i = 0, k = ast.paramCount; i < k; i++) {
                ExpressionNode arg = ast.args.getQuick(i);
                if (arg != null) {
                    ast.args.setQuick(i, extractNestedWindowFunctions(arg, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth));
                }
            }
        }

        // Store inner window model for later chaining (if it has columns)
        if (innerWindowModel.getBottomUpColumns().size() > 0) {
            innerWindowModels.add(innerWindowModel);
            // Register inner window column aliases with the translating model's alias map
            // so they can be resolved when emitLiterals is called on the outer function.
            // This prevents the literal from being converted back to a function.
            ObjList<QueryColumn> innerCols = innerWindowModel.getBottomUpColumns();
            LowerCaseCharSequenceObjHashMap<CharSequence> aliasMap = translatingModel.getColumnNameToAliasMap();
            for (int i = 0, n = innerCols.size(); i < n; i++) {
                QueryColumn innerCol = innerCols.getQuick(i);
                CharSequence alias = innerCol.getAlias();
                if (alias != null && aliasMap.keyIndex(alias) > -1) {
                    aliasMap.put(alias, alias);
                }
            }
        }
    }

    /**
     * Extracts a constant long value from an expression node.
     * Handles both positive constants and unary minus expressions.
     */
    private long extractInvertedConstantLong(ExpressionNode node) throws NumericException {
        if (node.type == CONSTANT) {
            return Numbers.parseLong(node.token);
        }
        // Handle unary minus: -(constant)
        if (node.type == OPERATION && Chars.equals(node.token, "-") && node.paramCount == 1) {
            return -Numbers.parseLong(node.rhs.token);
        }
        throw NumericException.INSTANCE;
    }

    /**
     * Extracts nested window functions from an expression tree and replaces them with literal references.
     * Processes depth-first (innermost window functions first) by recursively processing children
     * before checking if the current node is a window function.
     *
     * @param node              The expression node to process (modified in-place)
     * @param innerWindowModel  Model to add extracted window functions to
     * @param translatingModel  Model for literal propagation
     * @param innerVirtualModel Virtual model for intermediate calculations
     * @param baseModel         Original table model
     * @param depth             Current nesting depth (for limiting recursion)
     * @return The possibly modified node (same node with modified children, or a literal if node was a window function)
     */
    private ExpressionNode extractNestedWindowFunctions(
            ExpressionNode node,
            IQueryModel innerWindowModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            int depth
    ) throws SqlException {
        if (node == null) {
            return null;
        }

        // If this node is a window function, first extract any nested windows from its arguments
        // to a deeper inner model, then add this window function to the current inner model
        if (node.windowExpression != null) {
            // Extract any nested window functions from THIS window function's arguments
            // This creates deeper inner models if needed (recursive structure)
            extractAndRegisterNestedWindowFunctions(node, translatingModel, innerVirtualModel, baseModel, depth + 1);

            // Validate that PARTITION BY and ORDER BY don't contain window functions
            validateNoWindowFunctionsInWindowSpec(node.windowExpression);

            // Compute hash once for both duplicate check and registration
            int hash = ExpressionNode.deepHashCode(node);

            // Check if an identical window function already exists (O(1) hash lookup + O(k) comparison where k is collision count)
            CharSequence existingAlias = findDuplicateWindowFunction(node, hash);
            if (existingAlias != null) {
                return nextLiteral(existingAlias);
            }

            // Now add this window function (with nested windows replaced by literals) to current inner model
            WindowExpression wc = node.windowExpression;
            CharSequence alias = wc.getAlias();
            if (alias == null) {
                // Use translatingModel for alias uniqueness to ensure inner window columns
                // get unique aliases across multiple inner window models
                alias = createColumnAlias(node, translatingModel);
                wc.of(alias, node);
                // Register the alias immediately so subsequent calls see it for uniqueness
                translatingModel.getAliasToColumnMap().putIfAbsent(alias, wc);
            }
            innerWindowModel.addBottomUpColumn(wc);
            // Register in hash map for future deduplication
            registerWindowFunction(wc, hash);
            // Emit literals referenced by the window column to inner models
            emitLiterals(node, translatingModel, innerVirtualModel, baseModel, true, true, false);
            return nextLiteral(alias);
        }

        // For non-window nodes, recursively process children
        if (node.paramCount < 3) {
            if (node.lhs != null) {
                node.lhs = extractNestedWindowFunctions(node.lhs, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth);
            }
            if (node.rhs != null) {
                node.rhs = extractNestedWindowFunctions(node.rhs, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth);
            }
        } else {
            for (int i = 0, k = node.paramCount; i < k; i++) {
                ExpressionNode arg = node.args.getQuick(i);
                if (arg != null) {
                    node.args.setQuick(i, extractNestedWindowFunctions(arg, innerWindowModel, translatingModel, innerVirtualModel, baseModel, depth));
                }
            }
        }

        return node;
    }

    private CharSequence findColumnByAst(ObjList<ExpressionNode> groupByNodes, ObjList<CharSequence> groupByAliases, ExpressionNode node) {
        for (int i = 0, max = groupByNodes.size(); i < max; i++) {
            ExpressionNode n = groupByNodes.getQuick(i);
            if (compareNodesExact(node, n)) {
                return groupByAliases.getQuick(i);
            }
        }
        return null;
    }

    private int findColumnIdxByAst(ObjList<ExpressionNode> groupByNodes, ExpressionNode node) {
        for (int i = 0, max = groupByNodes.size(); i < max; i++) {
            ExpressionNode n = groupByNodes.getQuick(i);
            if (compareNodesExact(node, n)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Looks up a duplicate window function in the hash map.
     * Returns the alias of an existing identical window function, or null if none found.
     *
     * @param node The window function expression node to look up
     * @param hash Pre-computed hash from ExpressionNode.deepHashCode(node)
     * @return The alias of an existing identical window function, or null if none found
     */
    private CharSequence findDuplicateWindowFunction(ExpressionNode node, int hash) {
        ObjList<QueryColumn> candidates = windowFunctionHashMap.get(hash);
        if (candidates != null) {
            for (int i = 0, n = candidates.size(); i < n; i++) {
                QueryColumn existing = candidates.getQuick(i);
                if (ExpressionNode.compareNodesExact(node, existing.getAst())) {
                    return existing.getAlias();
                }
            }
        }
        return null;
    }

    private int findInnerWindowModelOwnerIdx(ObjList<IQueryModel> innerWindowModels, CharSequence token) {
        for (int i = 0, n = innerWindowModels.size(); i < n; i++) {
            if (!innerWindowModels.getQuick(i).getAliasToColumnMap().excludes(token)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Walks the AST of a SELECT column and returns the position of the first
     * aggregate function that contains a window function in its arguments,
     * provided the column root is NOT itself that aggregate. Returns -1
     * otherwise.
     * <p>
     * The rewriter (extractAndRegisterNestedWindowFunctions) handles a window
     * function nested inside an aggregate as long as that aggregate sits at
     * the column root, e.g. {@code SELECT max(avg(x) OVER ()) FROM t GROUP BY cat}
     * or {@code SELECT max(abs(avg(x) OVER ())) FROM t GROUP BY cat}. Arbitrary
     * non-window subtrees under the root aggregate are fine because the
     * extractor recurses through them. What is NOT handled is any wrapping
     * AROUND the aggregate: an operator, function call, or CASE branch that
     * holds an aggregate-over-window falls back to a code path that fails
     * later with a cryptic "Aggregate function cannot be passed as an
     * argument" error pointing at the inner window. Reject those upfront with
     * a clear message instead.
     * <p>
     * Caller must invoke findWindowFunctionOutsideAggregatePos first (enforced
     * by an {@code assert}), which rejects any window function sitting outside
     * an aggregate. By the time this walker runs, the only window functions
     * reachable from {@code root} live inside aggregate subtrees and are
     * detected via checkForChildWindowFunctions on each candidate aggregate.
     * <p>
     * Time complexity is linear in the AST size: the outer walker skips the
     * subtree of every aggregate it visits (popping from sqlNodeStack instead
     * of descending), and aggregate subtrees are mutually disjoint, so each
     * node is visited at most twice across the outer walk and the
     * checkForChildWindowFunctions calls.
     */
    private int findInvalidAggregateOverWindowPos(ExpressionNode root) {
        final FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
        assert findWindowFunctionOutsideAggregatePos(root) == -1
                : "caller must invoke findWindowFunctionOutsideAggregatePos first";
        // Aggregate at the column root is the supported case; the extractor
        // recurses through any non-window subtree underneath it.
        if (root.type == FUNCTION && root.windowExpression == null && cache.isGroupBy(root.token)) {
            return -1;
        }
        sqlNodeStack.clear();
        ExpressionNode node = root;
        while (node != null) {
            if (node.type == FUNCTION && cache.isGroupBy(node.token)) {
                if (checkForChildWindowFunctions(sqlNodeStack2, node)) {
                    return node.position;
                }
                node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
                continue;
            }
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                if (node.lhs != null) {
                    node = node.lhs;
                } else if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            } else {
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        sqlNodeStack.push(arg);
                    }
                }
                node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
            }
        }
        return -1;
    }

    private QueryColumn findQueryColumnByAst(ObjList<QueryColumn> bottomUpColumns, ExpressionNode node) {
        for (int i = 0, max = bottomUpColumns.size(); i < max; i++) {
            QueryColumn qc = bottomUpColumns.getQuick(i);
            if (compareNodesExact(qc.getAst(), node)) {
                return qc;
            }
        }
        return null;
    }

    private CharSequence findTimestamp(IQueryModel model) {
        if (model != null) {
            CharSequence timestamp;
            if (model.getTimestamp() != null) {
                timestamp = model.getTimestamp().token;
            } else {
                timestamp = findTimestamp(model.getNestedModel());
            }

            if (timestamp != null) {
                CharSequence result = model.getColumnNameToAliasMap().get(timestamp);
                if (result != null) {
                    return result;
                }
                // CTE wrapper models may have empty columnNameToAliasMap.
                // Fall back to checking if the timestamp is a known alias.
                if (model.getAliasToColumnMap().get(timestamp) != null) {
                    return timestamp;
                }
            }
        }
        return null;
    }

    private CharSequence findVisibleSubsampleTimestamp(IQueryModel model) {
        if (model == null) {
            return null;
        }
        // A timestamp designated on this model is authoritative. It may be translated to an output
        // alias (for example SAMPLE BY ts -> bucket), but it must not be inferred merely because an
        // unrelated projected expression happens to use the same alias.
        if (model.getTimestamp() != null) {
            final CharSequence timestamp = model.getTimestamp().token;
            final CharSequence alias = model.getColumnNameToAliasMap().get(timestamp);
            if (alias != null) {
                return alias;
            }
            if (model.getAliasToColumnMap().get(timestamp) != null || isSubsampleTimestampPassThroughProjection(model)) {
                return timestamp;
            }
            return null;
        }

        final CharSequence nestedTimestamp = findVisibleSubsampleTimestamp(model.getNestedModel());
        if (nestedTimestamp == null) {
            return null;
        }
        if (isSubsampleTimestampPassThroughProjection(model)) {
            if (hasWildcardColumn(model.getColumns()) || hasWildcardColumn(model.getBottomUpColumns())) {
                // A wildcard is NOT an identity mapping for the designated timestamp: expansion runs
                // later (rewriteSelectClause) and dedups aliases in projection order, so an earlier
                // column claiming the timestamp's name renames the designated column (SELECT b.ts, a.*
                // -> b.ts owns "ts", a.ts becomes "ts1"). Mirror the expansion exactly as
                // chooseSubsampleKeepAlias does and return the alias the designated timestamp will
                // actually receive; null means the projection hides it (e.g. SELECT b.* over a JOIN),
                // which the caller reports with the documented "SELECT list must include it
                // unchanged" error instead of silently sampling a like-named column.
                return resolveWildcardSubsampleTimestampAlias(model, model.getNestedModel(), nestedTimestamp);
            }
            return nestedTimestamp;
        }

        // An explicit projection preserves designation only through a literal reference to the
        // incoming designated timestamp. Alias equality alone is insufficient: `42 AS ts` and
        // `'2024-01-01'::TIMESTAMP AS ts` are ordinary computed columns, not designated timestamps.
        final boolean rewrittenSampleBy = model.getNestedModel() != null
                && model.getNestedModel().getFillStride() != null;
        QueryColumn column = findDesignatedTimestampProjection(model.getColumns(), nestedTimestamp, rewrittenSampleBy, model.getNestedModel());
        if (column == null) {
            column = findDesignatedTimestampProjection(model.getBottomUpColumns(), nestedTimestamp, rewrittenSampleBy, model.getNestedModel());
        }
        return column != null ? column.getAlias() : null;
    }

    private QueryColumn findDesignatedTimestampProjection(
            ObjList<QueryColumn> columns,
            CharSequence sourceColumn,
            boolean rewrittenSampleBy,
            IQueryModel fromModel
    ) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn column = columns.getQuick(i);
            final ExpressionNode ast = column.getAst();
            if (ast != null && ast.type == LITERAL && isDesignatedTimestampReference(ast.token, sourceColumn, fromModel)) {
                return column;
            }
            // rewriteSampleBy replaces the designated timestamp with this exact bucket-floor function.
            // It is the only computed projection that carries designation through this rewrite.
            if (rewrittenSampleBy
                    && ast != null
                    && ast.type == FUNCTION
                    && Chars.equalsIgnoreCase(ast.token, TimestampFloorFromOffsetUtcFunctionFactory.NAME)
                    && expressionContainsLiteral(ast, sourceColumn, fromModel)) {
                return column;
            }
        }
        return null;
    }

    private boolean expressionContainsLiteral(ExpressionNode node, CharSequence columnName, IQueryModel fromModel) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL && isDesignatedTimestampReference(node.token, columnName, fromModel)) {
            return true;
        }
        if (expressionContainsLiteral(node.lhs, columnName, fromModel) || expressionContainsLiteral(node.rhs, columnName, fromModel)) {
            return true;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (expressionContainsLiteral(node.args.getQuick(i), columnName, fromModel)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A projected literal carries the designated timestamp only if it IS the designated name
     * (unqualified) or it is a qualified reference whose prefix resolves to the primary FROM
     * model - the only model that can own the designation (findSubsampleSourceTimestamp and the
     * findVisibleSubsampleTimestamp recursion walk getNestedModel() only; join branches hang off
     * nested.getJoinModels()[1..] and can never own it).
     */
    private static boolean isDesignatedTimestampReference(
            CharSequence token, CharSequence sourceColumn, IQueryModel fromModel
    ) {
        // Whole-token match first, mirroring matchesColumnName, so unqualified behavior stays
        // bit-identical for every token, including a dotted alias that exactly equals the name.
        if (Chars.equalsIgnoreCase(token, sourceColumn)) {
            return true;
        }
        // Quote-aware split (house idiom): a quoted alias containing a dot, "a.b".ts, defeats
        // a plain lastIndexOf split.
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        if (dot < 0) {
            return false;
        }
        // The suffix must be the designated name (exact, case-insensitive - same as today).
        if (!Chars.equalsIgnoreCase(sourceColumn, token, dot + 1, token.length())) {
            return false;
        }
        // The prefix must resolve to the primary FROM model. Normalize quotes exactly as
        // QueryModel.getModelAliasIndex does; model aliases and table names are stored unquoted
        // (SqlParser.literal unquotes them at parse time).
        int lo = 0;
        int hi = dot;
        if (hi - lo > 1 && token.charAt(lo) == '"' && token.charAt(hi - 1) == '"') {
            lo++;
            hi--;
        }
        if (fromModel == null) {
            return false;
        }
        // The alias, or the table name when unaliased - mirrors collectModelAlias.
        final ExpressionNode owner = fromModel.getAlias() != null
                ? fromModel.getAlias()
                : fromModel.getTableNameExpr();
        return owner != null && Chars.equalsIgnoreCase(owner.token, token, lo, hi);
    }

    private static boolean isSubsampleKeepFilter(IQueryModel model) {
        if (model.getSelectModelType() != IQueryModel.SELECT_MODEL_NONE) {
            return false;
        }
        final ExpressionNode where = model.getWhereClause();
        if (where == null || where.type != LITERAL) {
            return false;
        }
        final IQueryModel windowModel = model.getNestedModel();
        if (windowModel == null || windowModel.getSelectModelType() != IQueryModel.SELECT_MODEL_WINDOW) {
            return false;
        }
        // Resolve the actual internal flag, not its spelling: user columns can have the same name,
        // and desugarSubsample escapes the helper alias when the completed projection collides.
        final QueryColumn column = windowModel.getAliasToColumnMap().get(where.token);
        return column instanceof WindowExpression window && window.isSubsampleKeepFlag();
    }

    private static boolean isSubsamplePassThroughProjection(IQueryModel model) {
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE) {
            return true;
        }
        return hasWildcardColumn(model.getColumns()) || hasWildcardColumn(model.getBottomUpColumns());
    }

    private static boolean isSubsampleTimestampPassThroughProjection(IQueryModel model) {
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE) {
            // Rewrites such as PIVOT build NONE models with explicit output columns. Those columns
            // form a projection boundary, while leaf and empty wrapper NONE models pass through.
            return model.getNestedModel() == null
                    || (model.getColumns().size() == 0 && model.getBottomUpColumns().size() == 0);
        }
        return hasWildcardColumn(model.getColumns()) || hasWildcardColumn(model.getBottomUpColumns());
    }

    private static boolean hasWildcardColumn(ObjList<QueryColumn> columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = columns.getQuick(i).getAst();
            if (ast != null && ast.isWildcard()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Finds the position of the first window function or pure window function name in an expression tree.
     * Returns -1 if no window function is found.
     */
    private int findWindowFunctionOrNamePosition(ExpressionNode node) {
        if (node == null) {
            return -1;
        }
        FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
        if (node.windowExpression != null ||
                (node.type == FUNCTION && cache.isPureWindowFunction(node.token))) {
            return node.position;
        }
        // Check children using paramCount to distinguish binary nodes from variadic nodes
        if (node.paramCount < 3) {
            if (node.lhs != null) {
                int pos = findWindowFunctionOrNamePosition(node.lhs);
                if (pos >= 0) return pos;
            }
            if (node.rhs != null) {
                int pos = findWindowFunctionOrNamePosition(node.rhs);
                if (pos >= 0) return pos;
            }
        } else {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                int pos = findWindowFunctionOrNamePosition(node.args.getQuick(i));
                if (pos >= 0) return pos;
            }
        }
        return -1;
    }

    /**
     * Walks the AST of a SELECT column and returns the position of the first
     * window function that is NOT wrapped inside an aggregate function.
     * Returns -1 if no such window function exists.
     * <p>
     * A window function here means either a function node carrying an OVER
     * clause ({@code windowExpression != null}) or a pure window function name
     * (e.g. {@code row_number}, {@code rank}) that cannot be an aggregate.
     * Functions that also exist as aggregates ({@code sum}, {@code avg}, ...)
     * only qualify when they carry an OVER clause.
     * <p>
     * Window functions inside aggregates (e.g. {@code max(avg(x) OVER (...))})
     * are handled by the inner window model propagation pipeline and must not
     * be flagged here. Window functions outside aggregates mixed with
     * aggregates or GROUP BY (e.g. {@code avg(x) - avg(x) OVER ()}) have no
     * valid execution plan and must be rejected by the caller.
     */
    private int findWindowFunctionOutsideAggregatePos(ExpressionNode node) {
        sqlNodeStack.clear();
        final FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
        // ExpressionNode.paramCount invariants (documented on the field):
        // paramCount == 1: rhs only; paramCount == 2: lhs and rhs; paramCount > 2: args.
        while (node != null) {
            if (node.windowExpression != null
                    || (node.type == FUNCTION && cache.isPureWindowFunction(node.token))) {
                return node.position;
            }
            // Skip subtrees rooted at an aggregate function. The parser never
            // attaches windowExpression to a plain aggregate, and the check
            // above has already returned for any window function node, so any
            // isGroupBy FUNCTION reaching this point is a genuine aggregate.
            if (node.type == FUNCTION && cache.isGroupBy(node.token)) {
                node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
                continue;
            }
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                if (node.lhs != null) {
                    node = node.lhs;
                } else if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            } else {
                // Variadic nodes (e.g. CASE expressions) store children in args.
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        sqlNodeStack.push(arg);
                    }
                }
                node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
            }
        }
        return -1;
    }

    /**
     * Returns the position of the leftmost window function, i.e. a function node carrying an
     * OVER clause, anywhere in the expression tree, or -1 if there is none. Unlike
     * {@link #findWindowFunctionOrNamePosition(ExpressionNode)}, a pure window function name
     * without OVER doesn't count; function parsing reports that one with its own error.
     */
    private int findWindowFunctionPosition(ExpressionNode node) {
        sqlNodeStack.clear();
        // ExpressionNode.paramCount invariants (documented on the field):
        // paramCount == 1: rhs only; paramCount == 2: lhs and rhs; paramCount > 2: args,
        // stored in reverse order, so the stack pops the leftmost argument first.
        while (node != null) {
            if (node.windowExpression != null) {
                return node.position;
            }
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
                if (node.lhs != null) {
                    node = node.lhs;
                } else {
                    node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
                }
            } else {
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        sqlNodeStack.push(arg);
                    }
                }
                node = sqlNodeStack.isEmpty() ? null : sqlNodeStack.poll();
            }
        }
        return -1;
    }

    private void fixTimestampAndCollectMissingTokens(
            ExpressionNode node,
            CharSequence timestampColumn,
            CharSequence timestampAlias,
            CharSequenceHashSet missingTokens
    ) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == LITERAL) {
                if (Chars.equalsIgnoreCase(node.token, timestampColumn)) {
                    node.token = timestampAlias;
                } else {
                    missingTokens.add(node.token);
                }
            }

            if (node.paramCount < 3) {
                if (node.lhs != null) {
                    sqlNodeStack.push(node.lhs);
                }

                if (node.rhs != null) {
                    node = node.rhs;
                    continue;
                }
            } else {
                for (int i = 1, k = node.paramCount; i < k; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
                node = node.args.getQuick(0);
                continue;
            }

            if (!sqlNodeStack.isEmpty()) {
                node = sqlNodeStack.poll();
            } else {
                node = null;
            }
        }
    }

    private Function getLoFunction(ExpressionNode limit, SqlExecutionContext executionContext) throws SqlException {
        final Function func = functionParser.parseFunction(limit, EmptyRecordMetadata.INSTANCE, executionContext);
        final int type = func.getType();
        if (limitTypes.excludes(type)) {
            return null;
        }
        func.init(null, executionContext);
        return func;
    }

    /**
     * Gets or creates a list for storing QueryColumns with the given hash.
     */
    private ObjList<QueryColumn> getOrCreateColumnListForHash(int hash) {
        ObjList<QueryColumn> list = windowFunctionHashMap.get(hash);
        if (list == null) {
            list = windowColumnListPool.next();
            windowFunctionHashMap.put(hash, list);
        }
        return list;
    }

    private ObjList<ExpressionNode> getOrderByAdvice(IQueryModel model, int orderByMnemonic) {
        orderByAdvice.clear();
        ObjList<ExpressionNode> orderBy = model.getOrderBy();

        int len = orderBy.size();
        if (len == 0) {
            // propagate advice in case nested model can implement it efficiently (e.g., with backward scan)
            if (orderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT && model.getOrderByAdvice().size() > 0) {
                orderBy = model.getOrderByAdvice();
                len = orderBy.size();
            } else {
                return orderByAdvice;
            }
        }

        LowerCaseCharSequenceObjHashMap<QueryColumn> map = model.getAliasToColumnMap();
        for (int i = 0; i < len; i++) {
            ExpressionNode orderByNode = orderBy.getQuick(i);
            QueryColumn queryColumn = map.get(orderByNode.token);
            if (queryColumn == null) { // order by can't be pushed down
                orderByAdvice.clear();
                break;
            }

            if (queryColumn.getAst().type == LITERAL) {
                orderByAdvice.add(queryColumn.getAst());
            } else {
                orderByAdvice.clear();
                break;
            }
        }
        return orderByAdvice;
    }

    private IntList getOrderByAdviceDirection(IQueryModel model, int orderByMnemonic) {
        IntList orderByDirection = model.getOrderByDirection();
        if (model.getOrderBy().size() == 0
                && orderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT) {
            return model.getOrderByDirectionAdvice();
        }
        return orderByDirection;
    }

    private QueryColumn getQueryColumn(IQueryModel model, CharSequence columnName, int dot) {
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        QueryColumn column = null;
        if (dot == -1) {
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                QueryColumn qc = joinModels.getQuick(i).getAliasToColumnMap().get(columnName);
                if (qc == null) {
                    continue;
                }
                if (column != null) {
                    return null;//more than one column match
                }
                column = qc;
            }
        } else {
            int index = model.getModelAliasIndex(columnName, 0, dot);
            if (index == -1) {
                return null;
            }
            return joinModels.getQuick(index).getAliasToColumnMap().get(columnName, dot + 1, columnName.length());
        }
        return column;
    }

    private ExpressionNode getLatestKeySelector(IQueryModel root, SqlExecutionContext executionContext) throws SqlException {
        if (!isLatestKeyModel(root, false, true) || root.getSelectModelType() != SELECT_MODEL_CHOOSE) {
            return null;
        }
        IQueryModel outer = root;
        // ORDER BY on an unselected column introduces a choose layer that hides the sort column.
        if (outer.getNestedModel() != null && outer.getNestedModel().getSelectModelType() == SELECT_MODEL_CHOOSE) {
            if (root.getOrderBy().size() > 0 || root.getLimitLo() != null || root.getLimitHi() != null) {
                return null;
            }
            outer = outer.getNestedModel();
            if (!isLatestKeyModel(outer, false, true) || outer.getOrderBy().size() == 0) {
                return null;
            }
        }
        final IQueryModel filter = outer.getNestedModel();
        if (!isLatestKeyModel(filter, true, false) || filter.getSelectModelType() != SELECT_MODEL_NONE
                || filter.getTableNameExpr() != null || filter.getWhereClause() == null) {
            return null;
        }
        final IQueryModel projection = filter.getNestedModel();
        if (!isLatestKeyModel(projection, false, false) || projection.getSelectModelType() != SELECT_MODEL_CHOOSE) {
            return null;
        }
        final IQueryModel table = projection.getNestedModel();
        if (!isLatestKeyModel(table, false, false) || table.getSelectModelType() != SELECT_MODEL_NONE
                || table.getNestedModel() != null || table.getTableNameExpr() == null
                || table.getTableNameExpr().type != LITERAL || table.getLatestBy().size() != 1
                || root.getLatestBy().size() > 0 || outer.getLatestBy().size() > 0
                || filter.getLatestBy().size() > 0 || projection.getLatestBy().size() > 0) {
            return null;
        }
        final QueryColumn key = getLatestSourceColumn(table, table, table.getLatestBy().getQuick(0));
        if (key == null || !ColumnType.isSymbol(getQueryColumnType(table, key))) {
            return null;
        }
        ExpressionNode selector = null;
        final ObjList<ExpressionNode> conjuncts = filter.parseWhereClause();
        try {
            for (int i = 0, n = conjuncts.size(); i < n; i++) {
                ExpressionNode node = conjuncts.getQuick(i);
                if (isLatestKeySelector(node, filter, table, key, executionContext)) {
                    if (selector == null) {
                        selector = node;
                    }
                } else if (!isLatestKeyResidual(node, filter, table)) {
                    return null;
                }
            }
        } finally {
            filter.getParsedWhere().clear();
        }
        if (selector == null) {
            return null;
        }
        boolean hasKeyOrder = false;
        for (int i = 0, n = outer.getOrderBy().size(); i < n; i++) {
            QueryColumn column = getLatestSourceColumn(outer, table, outer.getOrderBy().getQuick(i));
            if (column == null) {
                return null;
            }
            hasKeyOrder |= column == key;
        }
        if ((outer.getLimitLo() != null || outer.getLimitHi() != null)
                && !Chars.equals(selector.token, "=")
                && !(isInKeyword(selector.token) && selector.paramCount == 2)
                && !hasKeyOrder) {
            return null;
        }
        return selector;
    }

    private QueryColumn getLatestSourceColumn(IQueryModel model, IQueryModel table, ExpressionNode node) {
        if (node == null || node.type != LITERAL) {
            return null;
        }
        CharSequence token = node.token;
        while (model != null) {
            final QueryColumn column = getQueryColumn(model, token, Chars.indexOfLastUnquoted(token, '.'));
            if (column == null || column.getAst() == null || column.getAst().type != LITERAL) {
                return null;
            }
            if (model == table) {
                return column;
            }
            // A NONE layer copies its source's output map; only CHOOSE evaluates the alias mapping.
            token = model.getSelectModelType() == SELECT_MODEL_NONE ? column.getName() : column.getAst().token;
            model = model.getNestedModel();
        }
        return null;
    }

    private int getQueryColumnType(IQueryModel model, QueryColumn column) {
        while (column != null && column.getColumnType() < 0) {
            final ExpressionNode ast = column.getAst();
            model = model.getNestedModel();
            if (ast == null || ast.type != LITERAL || model == null) {
                return -1;
            }
            column = findOutputColumn(model, ast.token);
            if (column == null) {
                final CharSequence alias = model.getColumnNameToAliasMap().get(ast.token);
                if (alias != null) {
                    column = model.getAliasToColumnMap().get(alias);
                }
            }
        }
        return column != null ? column.getColumnType() : -1;
    }

    // The type of the column of the FROM clause of a model, source, that a column name names, resolved through the
    // models under it like getQueryColumnType() does: of the join model a qualified name names, or else of the one join
    // model that has a column of the name, or -1 when the optimiser has not resolved it. getQueryColumnType() looks a
    // name up in the first model of a join only.
    private int getSourceColumnType(IQueryModel source, CharSequence token) {
        final ObjList<IQueryModel> joinModels = source.getJoinModels();
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        final int joinIndex = dot > -1 ? source.getModelAliasIndex(token, 0, dot) : -1;
        IQueryModel model = source;
        QueryColumn column = null;
        if (joinIndex > -1) {
            model = joinModels.getQuick(joinIndex);
            column = model.getAliasToColumnMap().get(token, dot + 1, token.length());
        } else if (dot == -1 && joinModels.size() > 1) {
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel joinModel = joinModels.getQuick(i);
                final QueryColumn joinColumn = joinModel.getAliasToColumnMap().get(token);
                if (joinColumn != null) {
                    if (column != null) {
                        // ambiguous
                        return -1;
                    }
                    model = joinModel;
                    column = joinColumn;
                }
            }
        } else {
            column = findOutputColumn(source, token);
            if (column == null) {
                final CharSequence alias = source.getColumnNameToAliasMap().get(token);
                if (alias != null) {
                    column = source.getAliasToColumnMap().get(alias);
                }
            }
        }
        if (column == null) {
            return -1;
        }
        if (column.getColumnType() > -1) {
            return column.getColumnType();
        }
        final ExpressionNode ast = column.getAst();
        final IQueryModel nested = model.getNestedModel();
        return ast != null && ast.type == LITERAL && nested != null ? getSourceColumnType(nested, ast.token) : -1;
    }

    /**
     * Gets the timestamp column name for pushdown validation.
     * Returns the timestamp alias or designated timestamp token.
     */
    private CharSequence getTimestampColumnForPushdown(IQueryModel model) {
        CharSequence alias = model.getTimestampOffsetAlias();
        if (alias != null) {
            return alias;
        }
        ExpressionNode ts = model.getTimestamp();
        if (ts != null) {
            return ts.token;
        }
        return null;
    }

    private CharSequence getTranslatedColumnAlias(IQueryModel model, IQueryModel stopModel, CharSequence token) {
        if (model == stopModel) {
            return token;
        }

        CharSequence nestedAlias = getTranslatedColumnAlias(model.getNestedModel(), stopModel, token);

        if (nestedAlias != null) {
            CharSequence alias = model.getColumnNameToAliasMap().get(nestedAlias);
            if (alias == null) {
                tempQueryModel = model;
                tempColumnAlias = nestedAlias;
            }
            return alias;
        } else {
            return null;
        }
    }

    // The guard decides at execution time whether the compensated row stands: a LIMIT
    // known only per execution (a bind variable), or a body filter lifted into the
    // guard to judge the compensated value. Emit the decision as SQL:
    //   case when <guard> then <compensated template> else null end
    // A lifted-filter guard references the count through a placeholder, which becomes
    // the compensated template here. The carrier projection owns this function; hoisted
    // WHERE terms read the carrier alias so all consumers observe the same guarded value.
    private ExpressionNode guardedLateralCountTemplate(ExpressionNode template, ExpressionNode guard) {
        if (guard == null) {
            return ExpressionNode.deepClone(expressionNodePool, template);
        }
        ExpressionNode caseNode = expressionNodePool.next().of(FUNCTION, "case", 0, template.position);
        caseNode.paramCount = 3;
        caseNode.args.add(expressionNodePool.next().of(CONSTANT, "null", 0, template.position));
        caseNode.args.add(ExpressionNode.deepClone(expressionNodePool, template));
        caseNode.args.add(substituteLateralCountPlaceholder(
                ExpressionNode.deepClone(expressionNodePool, guard), template
        ));
        return caseNode;
    }

    // Whether the column does work of a fixed size for each row it reads: any column but an aggregate, and an aggregate
    // whose state keeps its size, unlike count_distinct(), which hashes every value into a set that grows with the
    // values it counts, see addComputedRowColumn().
    private boolean hasFixedSizeState(QueryColumn column) {
        final ExpressionNode ast = column.getAst();
        return ast.type != FUNCTION
                || !functionParser.getFunctionFactoryCache().isGroupBy(ast.token)
                || fixedSizeStateGroupByFunctions.contains(ast.token);
    }

    private boolean hasLateralCountCompensatedRef(ExpressionNode node, IQueryModel translatingModel, IQueryModel baseModel) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL) {
            return lateralCountTemplateForRef(node.token, translatingModel, baseModel) != null;
        }
        if (node.paramCount < 3) {
            return hasLateralCountCompensatedRef(node.lhs, translatingModel, baseModel)
                    || hasLateralCountCompensatedRef(node.rhs, translatingModel, baseModel);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (hasLateralCountCompensatedRef(node.args.getQuick(i), translatingModel, baseModel)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasNoAggregateQueryColumns(IQueryModel model) {
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, k = columns.size(); i < k; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.getAst().type != LITERAL) {
                if (qc.getAst().type == FUNCTION) {
                    if (functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token)) {
                        return false;
                    } else if (functionParser.getFunctionFactoryCache().isCursor(qc.getAst().token)) {
                        continue;
                    }
                }

                if (checkForChildAggregates(qc.getAst())) {
                    return false;
                }
            }
        }
        return true;
    }

    // Whether the model, or a model it reads, is a SAMPLE BY whose FILL fills its empty buckets. Code generation fills
    // the empty buckets of a SAMPLE BY with the fill values of the aggregates the query keeps of it, see
    // SqlCodeGenerator.generateSampleBy(), and keeps none of a list of fill values when the query keeps no aggregate,
    // as with only the one column addRowColumnIfNoTopDownColumns() picks: the SAMPLE BY would return no filled bucket.
    // A model that reads such a SAMPLE BY keeps every column instead, whatever the fill.
    private boolean hasSampleByFill(IQueryModel model) {
        try {
            return hasSampleByFill0(model);
        } finally {
            tempSampleByFillModels.clear();
        }
    }

    // The optimiser shares models, as it does the left side of a LATERAL join, so the walk visits each model once. A
    // SAMPLE BY with no FILL, or with FILL(NONE), fills no bucket, also once rewriteSampleBy() has given it the stride of
    // its buckets, so its rows do not depend on the aggregates the query keeps.
    private boolean hasSampleByFill0(@Nullable IQueryModel model) {
        for (IQueryModel m = model; m != null && tempSampleByFillModels.add(m); m = m.getNestedModel()) {
            if (hasNonNoneFill(m.getSampleByFill()) || hasNonNoneRewrittenFill(m)) {
                return true;
            }
            final ObjList<IQueryModel> joinModels = m.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                if (hasSampleByFill0(joinModels.getQuick(i))) {
                    return true;
                }
            }
            if (hasSampleByFill0(m.getUnionModel())) {
                return true;
            }
        }
        return false;
    }

    private boolean hasUnsupportedFunctionOrOperationInEquals(
            ExpressionNode node,
            int lhsColumnCount,
            int rhsColumnCount
    ) {
        if (lhsColumnCount == 1
                && rhsColumnCount == 0
                && node.lhs != null
                && node.lhs.type == LITERAL
                && node.rhs != null) {
            return !isEffectivelyConstantExpression(node.rhs);
        }
        if (lhsColumnCount == 0
                && rhsColumnCount == 1
                && node.rhs != null
                && node.rhs.type == LITERAL
                && node.lhs != null) {
            return !isEffectivelyConstantExpression(node.lhs);
        }
        return true;
    }

    private void hoistLateralCountWhereClause(
            IQueryModel baseModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel carrierModel
    ) throws SqlException {
        if (lateralCountTemplateMap.size() == 0
                || !baseModel.isOptimisable()
                || baseModel.getWhereClause() == null) {
            return;
        }
        baseModel.getParsedWhere().clear();
        final ObjList<ExpressionNode> terms = baseModel.parseWhereClause();
        final boolean isLegacyPrecedence = configuration.getCairoSqlLegacyOperatorPrecedence();
        ExpressionNode retained = null;
        ExpressionNode hoisted = null;
        for (int i = 0, n = terms.size(); i < n; i++) {
            ExpressionNode term = terms.getQuick(i);
            if (hasLateralCountCompensatedRef(term, translatingModel, baseModel)) {
                hoisted = concatFilters(
                        isLegacyPrecedence,
                        expressionNodePool,
                        hoisted,
                        rewriteLateralCountCompensatedRefs(term, translatingModel, innerVirtualModel, baseModel)
                );
            } else {
                retained = concatFilters(isLegacyPrecedence, expressionNodePool, retained, term);
            }
        }
        baseModel.getParsedWhere().clear();
        if (hoisted == null) {
            return;
        }
        baseModel.setWhereClause(retained);
        carrierModel.setWhereClause(concatFilters(
                isLegacyPrecedence,
                expressionNodePool,
                carrierModel.getWhereClause(),
                hoisted
        ));
    }

    private void homogenizeCrossJoins(IQueryModel parent) {
        ObjList<IQueryModel> joinModels = parent.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            IQueryModel m = joinModels.getQuick(i);
            JoinContext c = m.getJoinContext();

            if (m.getJoinType() == IQueryModel.JOIN_CROSS) {
                if (c != null && c.parents.size() > 0) {
                    m.setJoinType(IQueryModel.JOIN_INNER);
                }
            } else if (m.getJoinType() == IQueryModel.JOIN_LEFT_OUTER &&
                    c == null &&
                    m.getJoinCriteria() != null) {
                m.setJoinType(IQueryModel.JOIN_CROSS_LEFT);
            } else if (m.getJoinType() == IQueryModel.JOIN_RIGHT_OUTER &&
                    c == null &&
                    m.getJoinCriteria() != null) {
                m.setJoinType(IQueryModel.JOIN_CROSS_RIGHT);
            } else if (m.getJoinType() == IQueryModel.JOIN_FULL_OUTER &&
                    c == null &&
                    m.getJoinCriteria() != null) {
                m.setJoinType(IQueryModel.JOIN_CROSS_FULL);
            } else if (m.getJoinType() != IQueryModel.JOIN_ASOF &&
                    m.getJoinType() != IQueryModel.JOIN_SPLICE &&
                    m.getJoinType() != JOIN_UNNEST &&
                    (c == null || c.parents.size() == 0)
            ) {
                m.setJoinType(IQueryModel.JOIN_CROSS);
            }
        }
    }

    // SAMPLE BY over a subquery leaves the designated timestamp unset until code generation, but
    // the grouping sets rewrite needs it here. Find it the same way SUBSAMPLE does, so the query
    // behaves as if the subquery carried an explicit TIMESTAMP(...). A union, or an ORDER BY other
    // than ascending on the timestamp, loses the designated timestamp, as it does for SAMPLE BY
    // without grouping sets.
    private ExpressionNode inferGroupingSetsSampleByTimestamp(IQueryModel nested) throws SqlException {
        final IQueryModel subquery = nested.getNestedModel();
        boolean isOrdered = true;
        for (IQueryModel m = subquery; m != null && isOrdered; m = m.getNestedModel()) {
            isOrdered = m.getUnionModel() == null
                    && (m.getOrderBy().size() == 0
                    || (isOrderedByDesignatedTimestamp(m) && m.getOrderByDirection().getQuick(0) == IQueryModel.ORDER_DIRECTION_ASCENDING));
        }
        final CharSequence timestamp = isOrdered ? findVisibleSubsampleTimestamp(subquery) : null;
        if (timestamp == null) {
            throw SqlException.$(subquery.getModelPosition(), "base query does not provide designated TIMESTAMP column");
        }
        final ExpressionNode node = nextLiteral(timestamp, nested.getModelPosition());
        nested.setTimestamp(node);
        return node;
    }

    private void initialiseOperatorExpressions() {
        final OperatorRegistry registry = OperatorExpression.getRegistry();
        opGeq = registry.map.get(">=");
        opLt = registry.map.get("<");
        opAnd = registry.map.get("and");
    }

    private boolean isAmbiguousColumn(IQueryModel model, CharSequence columnName) {
        final int dot = Chars.indexOfLastUnquoted(columnName, '.');
        if (dot == -1) {
            ObjList<IQueryModel> joinModels = model.getJoinModels();
            int index = -1;
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                if (joinModels.getQuick(i).getColumnNameToAliasMap().excludes(columnName)) {
                    continue;
                }
                if (index != -1) {
                    return true;
                }
                index = i;
            }
        }
        return false;
    }

    /**
     * Returns true when more than one join model may expose the unqualified column
     * name. Unlike isAmbiguousColumn(), it reads the alias-to-column maps, which
     * validateColumnAndGetModelIndex() resolves names against and which are the only
     * maps that rewriteSelectClause() fills for a sub-query join model. Before that
     * rewrite, as in rewriteSampleBy(), a sub-query join model has no columns yet and
     * counts as exposing every name.
     */
    private boolean isAmbiguousJoinColumn(IQueryModel model, CharSequence columnName) {
        final int dot = Chars.indexOfLastUnquoted(columnName, '.');
        if (dot == -1) {
            final ObjList<IQueryModel> joinModels = model.getJoinModels();
            int index = -1;
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final LowerCaseCharSequenceObjHashMap<QueryColumn> columns = joinModels.getQuick(i).getAliasToColumnMap();
                final boolean isUnexpanded = joinModels.getQuick(i).getNestedModel() != null && columns.size() == 0;
                if (!isUnexpanded && columns.excludes(columnName)) {
                    continue;
                }
                if (index != -1) {
                    return true;
                }
                index = i;
            }
        }
        return false;
    }

    /**
     * Checks if the given expression is a constant integer (positive or negative).
     */
    private boolean isConstantIntegerExpression(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == CONSTANT) {
            try {
                Numbers.parseLong(node.token);
                return true;
            } catch (NumericException e) {
                return false;
            }
        }
        // Handle unary minus: -(constant)
        if (node.type == OPERATION && Chars.equals(node.token, "-") && node.paramCount == 1) {
            if (node.rhs != null && node.rhs.type == CONSTANT) {
                try {
                    Numbers.parseLong(node.rhs.token);
                    return true;
                } catch (NumericException e) {
                    return false;
                }
            }
            return false;
        }
        return false;
    }

    /**
     * Detects if the given expression is a dateadd function call with constant unit and stride,
     * where the timestamp argument references the nested model's designated timestamp or
     * a column that is itself a dateadd-transformed timestamp (for chained dateadd detection).
     *
     * @param ast         the expression node to check
     * @param nestedModel the nested model whose timestamp we're checking against
     * @return true if the expression is dateadd(unit, constant, timestamp)
     */
    private boolean isDateaddTimestampExpression(ExpressionNode ast, IQueryModel nestedModel) {
        if (ast == null || ast.type != FUNCTION) {
            return false;
        }
        if (!SqlKeywords.isDateaddKeyword(ast.token)) {
            return false;
        }
        if (ast.paramCount != 3) {
            return false;
        }

        // Args are reversed: args[0]=timestamp, args[1]=stride, args[2]=unit
        ObjList<ExpressionNode> args = ast.args;
        if (args.size() != 3) {
            return false;
        }

        ExpressionNode timestampArg = args.getQuick(0);
        ExpressionNode strideArg = args.getQuick(1);
        ExpressionNode unitArg = args.getQuick(2);

        // Check unit is constant char (like 'h', 'd', etc.)
        if (unitArg == null || unitArg.type != CONSTANT) {
            return false;
        }

        // Check stride is constant integer
        if (!isConstantIntegerExpression(strideArg)) {
            return false;
        }

        // Check timestamp arg references a timestamp column
        if (timestampArg == null || timestampArg.type != LITERAL) {
            return false;
        }

        // Check 1: Does it match the designated timestamp?
        // Use matchesColumnName to handle qualified references like v.timestamp
        ExpressionNode nestedTimestamp = nestedModel.getTimestamp();
        if (nestedTimestamp != null && matchesColumnName(timestampArg.token, nestedTimestamp.token)) {
            return true;
        }

        // Check 2: Does it match a column that has timestampColumnIndex set?
        // This handles chained dateadd: dateadd('d', -1, ts1) where ts1 is from dateadd('h', -1, timestamp)
        int tsColIndex = nestedModel.getTimestampColumnIndex();
        if (tsColIndex >= 0) {
            // Use getColumns() to match how the index was set in detectTimestampOffsetInfo
            ObjList<QueryColumn> cols = nestedModel.getColumns();
            if (tsColIndex < cols.size()) {
                QueryColumn tsCol = cols.getQuick(tsColIndex);
                if (matchesColumnName(timestampArg.token, tsCol.getAlias())) {
                    return true;
                }
            }
        }

        // Check 3: Does it match the timestampOffsetAlias? (for virtual models)
        CharSequence offsetAlias = nestedModel.getTimestampOffsetAlias();
        return offsetAlias != null && matchesColumnName(timestampArg.token, offsetAlias);
    }

    /**
     * Checks if the expression is dateadd(constant, constant, timestamp).
     */
    private boolean isDateaddWithTimestamp(ExpressionNode node, CharSequence timestampColumn) {
        if (node == null || node.type != FUNCTION) {
            return false;
        }
        if (!SqlKeywords.isDateaddKeyword(node.token)) {
            return false;
        }
        // dateadd has 3 arguments: unit, amount, timestamp
        if (node.args.size() != 3) {
            return false;
        }
        // args are in reverse order: [timestamp, amount, unit]
        ExpressionNode timestampArg = node.args.getQuick(0);
        ExpressionNode amountArg = node.args.getQuick(1);
        ExpressionNode unitArg = node.args.getQuick(2);

        // unit and amount must be constants
        if (!isSimpleConstant(unitArg) || !isSimpleConstant(amountArg)) {
            return false;
        }
        // timestamp argument must reference the timestamp column
        return isTimestampLiteral(timestampArg, timestampColumn);
    }

    /**
     * True when this model's own ORDER BY is exactly {@code ORDER BY <timestamp>} ascending, on one
     * unqualified column, with no LIMIT - an order-by that asks for nothing the model does not already
     * produce, rather than one that claims the row order or the row set.
     * <p>
     * Used by {@link #restateTimestampOrderForOrderSensitiveBase(IQueryModel)}. Everything it excludes is
     * excluded because restating a base order underneath it would be reasoning about an order or a row set
     * the user wrote: a DESC term, a term on another column, a leading or trailing extra term, an
     * expression rather than a plain column, and any LIMIT.
     */
    private boolean isAscendingTimestampOrderBy(IQueryModel model, CharSequence timestamp) {
        return model.getLimitLo() == null
                && isAscendingTimestampOrderTerm(model.getOrderBy(), model.getOrderByDirection(), timestamp);
    }

    /**
     * The same test against the order-by advice this model received from its parent rather than against
     * its own ORDER BY. Advice is the parent's requirement seen through a channel that does not record
     * which spelling produced it, so only the one spelling that asks for exactly the order
     * {@link #restateTimestampOrderForOrderSensitiveBase(IQueryModel)} restates is admitted; any other
     * advice still bails. That one spelling is what
     * {@code select * from (<sample by over a union> ) order by ts} produces, and it wants the merge for
     * the same reason the unwrapped spelling does.
     */
    private boolean isAscendingTimestampOrderByAdvice(IQueryModel model, CharSequence timestamp) {
        return model.getLimitLo() == null
                && isAscendingTimestampOrderTerm(model.getOrderByAdvice(), model.getOrderByDirectionAdvice(), timestamp);
    }

    private static boolean isAscendingTimestampOrderTerm(ObjList<ExpressionNode> terms, IntList directions, CharSequence timestamp) {
        if (terms.size() != 1 || directions.size() != 1) {
            return false;
        }
        if (directions.getQuick(0) != IQueryModel.ORDER_DIRECTION_ASCENDING) {
            return false;
        }
        final ExpressionNode term = terms.getQuick(0);
        return term.type == LITERAL && Chars.equalsIgnoreCase(term.token, timestamp);
    }

    // True when this model is a UNION ALL branch (has siblings via getUnionModel()) whose single-column
    // order-by advice resolves to the union's designated timestamp - the precondition for pushing that
    // timestamp order uniformly into every branch.
    private boolean isDesignatedTimestampUnionAllBranch(IQueryModel model, ObjList<ExpressionNode> orderByAdvice) {
        if (orderByAdvice.size() != 1
                || model.getUnionModel() == null
                || model.getSetOperationType() != IQueryModel.SET_OPERATION_UNION_ALL) {
            return false;
        }
        final CharSequence ts = findTimestamp(model);
        return ts != null && Chars.equalsIgnoreCase(orderByAdvice.getQuick(0).token, ts);
    }

    private boolean isEffectivelyConstantExpression(ExpressionNode node) {
        sqlNodeStack2.clear();
        while (node != null) {
            // Cast over a constant or bind variable is itself constant per query,
            // so accept BIND_VARIABLE leaves and the "cast" FUNCTION token. The
            // recursive walk verifies every child resolves to a constant /
            // bind / runtime-constant function, so cast over a column is still
            // correctly rejected.
            if (node.type != OPERATION
                    && node.type != CONSTANT
                    && node.type != BIND_VARIABLE
                    && !(node.type == FUNCTION && (functionParser.getFunctionFactoryCache().isRuntimeConstant(node.token) || SqlKeywords.isCastKeyword(node.token)))) {
                sqlNodeStack2.clear();
                return false;
            }

            if (node.lhs != null) {
                sqlNodeStack2.push(node.lhs);
            }
            for (int i = 0, n = node.args.size(); i < n; i++) {
                sqlNodeStack2.push(node.args.getQuick(i));
            }

            if (node.rhs != null) {
                node = node.rhs;
            } else if (!sqlNodeStack2.isEmpty()) {
                node = sqlNodeStack2.poll();
            } else {
                node = null;
            }
        }

        return true;
    }

    private boolean isFoldableConstantExpression(ExpressionNode node, SqlExecutionContext sqlExecutionContext) {
        if (!isEffectivelyConstantExpression(node)) {
            return false;
        }
        Function function = null;
        try {
            function = functionParser.parseFunction(
                    ExpressionNode.deepClone(expressionNodePool, node),
                    EmptyRecordMetadata.INSTANCE,
                    sqlExecutionContext
            );
            return function != null && function.isConstant();
        } catch (CairoException | ImplicitCastException | SqlException | UnsupportedOperationException ignored) {
            return false;
        } finally {
            Misc.free(function);
        }
    }

    /**
     * True when the ON clause of the homogenized CROSS_RIGHT/CROSS_FULL join at {@code boundaryIndex}
     * references a model that follows it in model order, e.g. {@code a RIGHT JOIN b ON b.k = c.k
     * JOIN c ...}. analyseEquals files such a conjunct in the outer join expression without a join
     * context, so that model can only execute before the outer join.
     */
    private boolean isForwardReferencingOuterJoin(IQueryModel parent, int boundaryIndex) throws SqlException {
        final ExpressionNode onClause = parent.getJoinModels().getQuick(boundaryIndex).getOuterJoinExpressionClause();
        if (onClause == null) {
            return false;
        }
        final IntHashSet refs = intHashSetPool.next();
        literalCollector.withModel(parent);
        literalCollector.resetCounts();
        traversalAlgo.traverse(onClause, literalCollector.to(refs));
        for (int i = 0, n = refs.size(); i < n; i++) {
            if (refs.get(i) > boundaryIndex) {
                return true;
            }
        }
        return false;
    }

    // Whether the column is a key of a model that groups its rows: a column of a SELECT that groups other than an
    // aggregate, or a grouping column of a HORIZON JOIN. Every read of the model needs the keys, see
    // retainGroupByKeysAsTopDownColumns().
    private boolean isGroupingKey(IQueryModel model, QueryColumn column) {
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY) {
            return column.getAst().type != FUNCTION || !functionParser.getFunctionFactoryCache().isGroupBy(column.getAst().token);
        }
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_HORIZON_JOIN) {
            final ObjList<QueryColumn> groupingColumns = model.getHorizonJoinContext().getGroupingColumns();
            for (int i = 0, n = groupingColumns.size(); i < n; i++) {
                if (Chars.equalsIgnoreCase(groupingColumns.getQuick(i).getAlias(), column.getAlias())) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isGroupingSetsPushdownSafe(
            IQueryModel model,
            ExpressionNode node,
            LowerCaseCharSequenceObjHashMap<CharSequence> aliases
    ) {
        if (node == null || !model.hasGroupingSets()) {
            return true;
        }
        if (node.type == LITERAL) {
            CharSequence token = node.token;
            int dot = Chars.indexOfLastUnquoted(token, '.');
            if (aliases != null) {
                CharSequence translated = aliases.get(token, dot + 1, token.length());
                if (translated != null) {
                    token = translated;
                    dot = Chars.indexOfLastUnquoted(token, '.');
                }
            }
            QueryColumn column = model.getAliasToColumnMap().get(token, dot + 1, token.length());
            if (column == null) {
                return false;
            }
            // Map keys to columns as the code generator does. The column a filter names can be
            // spelled like a key it does not read, as in SELECT b AS a ... GROUP BY ROLLUP(b), a,
            // where a filter on a reads b. A column that several keys share is safe to filter
            // only when none of them rolls up.
            boolean isKey = false;
            for (int k = 0, n = model.getGroupBy().size(); k < n; k++) {
                int columnIndex = GroupByUtils.findGroupingKeyColumnIndex(model, k);
                if (columnIndex > -1 && model.getColumns().getQuick(columnIndex) == column) {
                    // A rolled key gains NULL rows, so filtering its input changes the result.
                    ObjList<IntList> sets = model.getGroupingSets();
                    for (int s = 0, sn = sets.size(); s < sn; s++) {
                        if (!sets.getQuick(s).contains(k)) {
                            return false;
                        }
                    }
                    isKey = true;
                }
            }
            return isKey;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!isGroupingSetsPushdownSafe(model, node.args.getQuick(i), aliases)) {
                return false;
            }
        }
        return isGroupingSetsPushdownSafe(model, node.lhs, aliases)
                && isGroupingSetsPushdownSafe(model, node.rhs, aliases);
    }

    private boolean isIntegerConstant(@Nullable ExpressionNode n) {
        if (n == null || n.type != CONSTANT) {
            return false;
        }

        try {
            Numbers.parseLong(n.token);
            return true;
        } catch (NumericException ne) {
            return false;
        }
    }

    // whether the propagation in kept-whole mode has reached the limit of its work, see takeKeptWholeWork()
    private boolean isKeptWholeWorkExhausted() {
        return keptWholeWork >= KEPT_WHOLE_WORK_LIMIT;
    }

    private boolean isLateralCountTemplateResolvable(
            ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            CharSequence selfName
    ) {
        if (node == null) {
            return true;
        }
        if (node.type == LITERAL) {
            return Chars.equalsIgnoreCase(node.token, selfName)
                    || translatingModel.getColumnNameToAliasMap().get(node.token) != null
                    || isResolvableColumn(baseModel, innerVirtualModel, node.token, Chars.indexOfLastUnquoted(node.token, '.'));
        }
        if (node.paramCount < 3) {
            return isLateralCountTemplateResolvable(node.lhs, translatingModel, innerVirtualModel, baseModel, selfName)
                    && isLateralCountTemplateResolvable(node.rhs, translatingModel, innerVirtualModel, baseModel, selfName);
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!isLateralCountTemplateResolvable(node.args.getQuick(i), translatingModel, innerVirtualModel, baseModel, selfName)) {
                return false;
            }
        }
        return true;
    }

    private boolean isLatestKeyEquality(
            ExpressionNode node, IQueryModel model, IQueryModel table, QueryColumn key,
            SqlExecutionContext executionContext, boolean isBindAllowed
    ) throws SqlException {
        if (node.paramCount != 2 || !Chars.equals(node.token, "=")) {
            return false;
        }
        ExpressionNode value;
        if (getLatestSourceColumn(model, table, node.lhs) == key) {
            value = node.rhs;
        } else if (getLatestSourceColumn(model, table, node.rhs) == key) {
            value = node.lhs;
        } else {
            return false;
        }
        if (isLatestKeyLiteral(value)) {
            return true;
        }
        if (!isBindAllowed || value == null || value.type != BIND_VARIABLE) {
            return false;
        }
        final Function bind = SqlUtil.getBindVariableFunction(executionContext.getBindVariableService(), value.token);
        if (bind == null || (bind.getType() != ColumnType.STRING && bind.getType() != ColumnType.VARCHAR)) {
            return false;
        }
        // The deferred indexed single-key cursor cannot encode a runtime NULL symbol key.
        // Do not inspect the current bind value: a later execution may supply NULL.
        TableToken token = executionContext.getTableTokenIfExists(table.getTableNameExpr().token);
        if (token == null) {
            return false;
        }
        try (TableMetadata metadata = executionContext.getCairoEngine().getTableMetadata(token)) {
            int index = metadata.getColumnIndexQuiet(key.getAst().token);
            return index >= 0 && !IndexType.isIndexed(metadata.getColumnIndexType(index));
        }
    }

    private boolean isLatestKeyLiteral(ExpressionNode node) {
        return node != null && node.type == CONSTANT
                && (isNullKeyword(node.token) || Chars.isQuoted(node.token));
    }

    private boolean isLatestKeyModel(IQueryModel model, boolean hasOuterFilter, boolean hasOuterOrder) {
        if (model == null || !model.isOptimisable() || model.hasSharedRefs()
                || (model.getSelectModelType() != SELECT_MODEL_NONE && model.getSelectModelType() != SELECT_MODEL_CHOOSE)
                || model.getJoinModels().size() != 1 || model.getJoinType() != JOIN_NONE
                || model.getUnionModel() != null || model.getTableNameFunction() != null
                || model.isDistinct() || model.getSampleBy() != null || model.getGroupBy().size() > 0
                || model.getConstWhereClause() != null || model.getPostJoinWhereClause() != null
                || model.getParsedWhere().size() > 0 || (!hasOuterFilter && model.getWhereClause() != null)
                || (!hasOuterOrder && (model.getOrderBy().size() > 0 || model.getLimitLo() != null || model.getLimitHi() != null))) {
            return false;
        }
        ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            ExpressionNode ast = columns.getQuick(i).getAst();
            if (ast == null || ast.type != LITERAL) {
                return false;
            }
        }
        return true;
    }

    private boolean isLatestKeyResidual(ExpressionNode node, IQueryModel model, IQueryModel table) {
        if (node.paramCount != 2 || !(Chars.equals(node.token, "=") || Chars.equals(node.token, "!=")
                || Chars.equals(node.token, "<>") || Chars.equals(node.token, "<") || Chars.equals(node.token, "<=")
                || Chars.equals(node.token, ">") || Chars.equals(node.token, ">="))) {
            return false;
        }
        ExpressionNode value;
        if (getLatestSourceColumn(model, table, node.lhs) != null) {
            value = node.rhs;
        } else if (getLatestSourceColumn(model, table, node.rhs) != null) {
            value = node.lhs;
        } else {
            return false;
        }
        if (value == null || value.type != CONSTANT) {
            return false;
        }
        if (isLatestKeyLiteral(value) || isTrueKeyword(value.token) || isFalseKeyword(value.token) || isIntegerConstant(value)) {
            return true;
        }
        try {
            Numbers.parseDouble(value.token);
            return true;
        } catch (NumericException e) {
            return false;
        }
    }

    private boolean isLatestKeySelector(
            ExpressionNode node, IQueryModel model, IQueryModel table, QueryColumn key, SqlExecutionContext executionContext
    ) throws SqlException {
        if (node.token == null) {
            return false;
        }
        if (isInKeyword(node.token)) {
            if (node.paramCount < 2) {
                return false;
            }
            ExpressionNode column = node.paramCount == 2 ? node.lhs : node.args.getLast();
            if (getLatestSourceColumn(model, table, column) != key) {
                return false;
            }
            if (node.paramCount == 2) {
                return isLatestKeyLiteral(node.rhs);
            }
            for (int i = 0, n = node.args.size() - 1; i < n; i++) {
                if (!isLatestKeyLiteral(node.args.getQuick(i))) {
                    return false;
                }
            }
            return true;
        }
        if (!isOrKeyword(node.token)) {
            return isLatestKeyEquality(node, model, table, key, executionContext, true);
        }
        sqlNodeStack.clear();
        sqlNodeStack.push(node);
        try {
            while (!sqlNodeStack.isEmpty()) {
                ExpressionNode leaf = sqlNodeStack.pop();
                if (leaf.token == null) {
                    return false;
                }
                if (isOrKeyword(leaf.token) && leaf.paramCount == 2) {
                    sqlNodeStack.push(leaf.rhs);
                    sqlNodeStack.push(leaf.lhs);
                } else if (!isLatestKeyEquality(leaf, model, table, key, executionContext, false)) {
                    return false;
                }
            }
            return true;
        } finally {
            sqlNodeStack.clear();
        }
    }

    /**
     * Checks if a literal expression references the timestamp column, either directly or through
     * nested model aliases. This handles the case where qualified column references like "t.timestamp"
     * get resolved to aliases in intermediate translating models.
     */
    private boolean isLiteralTimestampReference(ExpressionNode ast, IQueryModel nested, CharSequence sourceTimestampName) {
        // First, check direct match
        if (matchesColumnName(ast.token, sourceTimestampName)) {
            return true;
        }

        // Check if ast.token references a column in the nested model that maps to the timestamp
        if (nested != null) {
            QueryColumn nestedCol = nested.getAliasToColumnMap().get(ast.token);
            if (nestedCol != null) {
                ExpressionNode nestedAst = nestedCol.getAst();
                return nestedAst != null && nestedAst.type == LITERAL && matchesColumnName(nestedAst.token, sourceTimestampName);
            }
        }
        return false;
    }

    private boolean isNullRejectingJoinConstant(
            ObjList<IQueryModel> joinModels,
            int modelIndex,
            CharSequence columnName,
            ExpressionNode constNode,
            SqlExecutionContext sqlExecutionContext
    ) {
        // Runtime constants may become NULL in another cached-plan execution, so require compile-time folding.
        if (!isFoldableConstantExpression(constNode, sqlExecutionContext)) {
            return false;
        }
        final IQueryModel model = joinModels.getQuick(modelIndex);
        final int dot = Chars.indexOfLastUnquoted(columnName, '.');
        final QueryColumn column = dot > -1
                ? model.getAliasToColumnMap().get(columnName, dot + 1, columnName.length())
                : model.getAliasToColumnMap().get(columnName);
        final int columnType = getQueryColumnType(model, column);
        if (columnType < 0) {
            return false;
        }

        // Evaluate the pushed equality on an outer join's NULL record to preserve type-specific NULL semantics.
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata(
                NULL_REJECTING_PROBE_COLUMN,
                columnType,
                IndexType.NONE,
                0,
                false,
                null
        ));

        final ExpressionNode columnNode = expressionNodePool.next().of(
                LITERAL,
                NULL_REJECTING_PROBE_COLUMN,
                0,
                constNode.position
        );
        final ExpressionNode equalityNode = expressionNodePool.next().of(OPERATION, "=", 0, constNode.position);
        equalityNode.lhs = columnNode;
        equalityNode.rhs = ExpressionNode.deepClone(expressionNodePool, constNode);
        equalityNode.paramCount = 2;

        Function function = null;
        Record nullRecord = null;
        try {
            nullRecord = NullRecordFactory.getInstance(metadata);
            function = functionParser.parseFunction(equalityNode, metadata, sqlExecutionContext);
            return function != null && !function.getBool(nullRecord);
        } catch (CairoException | ImplicitCastException | SqlException | UnsupportedOperationException ignored) {
            return false;
        } finally {
            Misc.free(function);
            Misc.freeIfCloseable(nullRecord);
        }
    }

    private boolean isRepeatableGroupingSetsPredicate(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        if (node.type == ExpressionNode.QUERY
                || (node.type == FUNCTION
                && !isInKeyword(node.token)
                && !isBetweenKeyword(node.token)
                && !isCastKeyword(node.token)
                && !functionParser.getFunctionFactoryCache().isRuntimeConstant(node.token))) {
            return false;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!isRepeatableGroupingSetsPredicate(node.args.getQuick(i))) {
                return false;
            }
        }
        return isRepeatableGroupingSetsPredicate(node.lhs) && isRepeatableGroupingSetsPredicate(node.rhs);
    }

    private boolean isResolvableColumn(
            IQueryModel baseModel,
            IQueryModel innerVirtualModel,
            CharSequence literal,
            int dot
    ) {
        final ObjList<IQueryModel> joinModels = baseModel.getJoinModels();
        if (dot == -1) {
            if (innerVirtualModel != null && innerVirtualModel.getAliasToColumnMap().contains(literal)) {
                return true;
            }
            int index = -1;
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                if (joinModels.getQuick(i).getAliasToColumnMap().excludes(literal)) {
                    continue;
                }
                if (index != -1) {
                    return false;
                }
                index = i;
            }
            return index != -1;
        }
        final int index = baseModel.getModelAliasIndex(literal, 0, dot);
        return index != -1
                && !joinModels.getQuick(index).getAliasToColumnMap().excludes(literal, dot + 1, literal.length());
    }

    /**
     * Checks if the expression is a simple constant value (not a function).
     * CONSTANT and LITERAL types are allowed (string/numeric constants).
     * FUNCTION types are rejected (like now(), sysdate, etc.).
     */
    private boolean isSimpleConstant(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        return switch (node.type) {
            case CONSTANT, LITERAL ->
                // CONSTANT is for numeric constants, LITERAL includes string constants
                // Column references are also LITERAL but are handled by literalCheckingVisitor
                    true;
            case OPERATION ->
                // Allow arithmetic on simple constants (e.g., 1 + 2)
                    isSimpleConstant(node.lhs) && isSimpleConstant(node.rhs);
            default ->
                // Reject FUNCTION (like now()), etc.
                    false;
        };
    }

    private boolean isSimpleIntegerColumn(ExpressionNode column, IQueryModel model) {
        return checkSimpleIntegerColumn(column, model) != null;
    }

    private boolean isTimestampLiteral(ExpressionNode node, CharSequence timestampColumn) {
        return node != null && node.type == LITERAL && matchesColumnName(node.token, timestampColumn);
    }

    /**
     * Checks if the given predicate references the model's timestamp column or offset alias.
     */
    private boolean isTimestampPredicate(ExpressionNode node, IQueryModel model) {
        // Check against the model's designated timestamp
        ExpressionNode ts = model.getTimestamp();
        if (ts != null && referencesColumn(node, ts.token)) {
            return true;
        }
        // Also check against the timestamp offset alias (for virtual models without timestamp designation)
        CharSequence alias = model.getTimestampOffsetAlias();
        return alias != null && referencesColumn(node, alias);
    }

    // Whether addTopDownColumn() gives the join model at index of projectionJoinHolder no column of the
    // projection emitKeptWholeProjection() emits. A dry run gives no join model a column, and records the ones
    // the column it emits reaches.
    private boolean isWithheldFromProjection(int joinIndex) {
        if (isKeptWholeDryRun) {
            keptWholeColumnJoins.getLast().add(joinIndex);
            return true;
        }
        return keptWholeWithheldJoins.contains(joinIndex);
    }

    // The outputs of the view a column of its SELECT, or of a branch of its set operation, serves: the one at
    // its position, or null when every read of the view needs the column, as it needs every column of a SELECT
    // DISTINCT and of a set operation other than UNION ALL, the keys of a SELECT that groups, and a column a
    // clause of the SELECT itself names.
    private @Nullable IntHashSet keptWholeOutputOrigins(IQueryModel model, QueryColumn column) {
        if (!model.allowsColumnsChange()) {
            return null;
        }
        if (keptWholeOrigins.keyIndex(model) < 0) {
            // Only the clauses of the SELECT itself give it top-down columns: it keeps those alone, and every read
            // needs them.
            assert keptWholeOrigins.get(model).keyIndex(column.getAlias()) < 0;
            return null;
        }
        // the columns of a SELECT, those its own clauses keep included, are the ones it selects
        final int index = model.getColumnAliasIndex(column.getAlias());
        assert index > -1;
        if (isGroupingKey(model, column)) {
            return null;
        }
        final IntHashSet origins = nextKeptWholeSet();
        origins.add(index);
        return origins;
    }

    /**
     * Checks if the model lacks timestamp information needed for offset detection.
     * Returns true if none of: designated timestamp, timestampColumnIndex, or timestampOffsetAlias are set.
     */
    private boolean lacksTimestampInfo(IQueryModel model) {
        if (model == null) {
            return true;
        }
        return model.getTimestamp() == null
                && model.getTimestampColumnIndex() < 0
                && model.getTimestampOffsetAlias() == null;
    }

    /**
     * Model index of the last master-nulling join that executes after every table referenced by a
     * multi-table predicate, or -1. {@code refModelIndexes} holds the referenced model indexes sorted
     * ascending. A later master-nulling join NULL-extends all tables joined before it, so anchoring a
     * WHERE predicate there holds it above any downstream join that NULL-extends a referenced table.
     * Falls back to model order when the execution order is not a full permutation.
     */
    private int lastNullingJoinAfterReferencedTables(IntList refModelIndexes) {
        final int n = refModelIndexes.size();
        if (!isNullingExecOrderValid) {
            // model-order fallback: outermost nulling join after the highest referenced model index
            // (refModelIndexes is sorted ascending, so the last entry is the highest)
            return nullingAnchorByModelPos.getQuick(refModelIndexes.getQuick(n - 1));
        }
        int maxExecPos = -1;
        int lastReferencedModelIndex = -1;
        for (int i = 0; i < n; i++) {
            final int modelIndex = refModelIndexes.getQuick(i);
            final int execPos = nullingExecPosByModel.getQuick(modelIndex);
            if (execPos > maxExecPos) {
                maxExecPos = execPos;
                lastReferencedModelIndex = modelIndex;
            }
        }
        return nullingAnchorByModelPos.getQuick(lastReferencedModelIndex);
    }

    private CharSequence lateralCountCarrierAliasForRef(CharSequence token, IQueryModel translatingModel, IQueryModel baseModel) {
        CharSequence alias = translatingModel.getColumnNameToAliasMap().get(token);
        if (alias == null) {
            QueryColumn column = translatingModel.getAliasToColumnMap().get(token);
            if (column == null) {
                return null;
            }
            alias = column.getAlias();
            return lateralCountTemplateMap.get(alias) != null && !isAmbiguousColumn(baseModel, token) ? alias : null;
        }
        return lateralCountTemplateMap.get(alias) != null ? alias : null;
    }

    private ExpressionNode lateralCountTemplateForRef(CharSequence token, IQueryModel translatingModel, IQueryModel baseModel) {
        CharSequence alias = lateralCountCarrierAliasForRef(token, translatingModel, baseModel);
        return alias != null ? lateralCountTemplateMap.get(alias) : null;
    }

    // Walks only the nested-model chain (not join models) because named windows are defined
    // on the masterModel and propagated through nesting, never on join models.
    // Stops at subquery boundaries to prevent resolving names from inner scopes.
    private WindowExpression lookupNamedWindow(IQueryModel model, CharSequence windowName) {
        IQueryModel current = model;
        while (current != null) {
            WindowExpression namedWindow = current.getNamedWindows().get(windowName);
            if (namedWindow != null) {
                return namedWindow;
            }
            if (current.isNestedModelIsSubQuery()) {
                break;
            }
            current = current.getNestedModel();
        }
        return null;
    }

    private ExpressionNode makeJoinAlias() {
        CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
        characterStoreEntry.put(IQueryModel.SUB_QUERY_ALIAS_PREFIX).put(defaultAliasCount++);
        return nextLiteral(characterStoreEntry.toImmutable());
    }

    private ExpressionNode makeModelAlias(CharSequence modelAlias, ExpressionNode node) {
        CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
        characterStoreEntry.put(modelAlias).put('.').put(node.token);
        final ExpressionNode alias = nextLiteral(characterStoreEntry.toImmutable(), node.position);
        alias.isTimestampOrderInherited = node.isTimestampOrderInherited;
        return alias;
    }

    private ExpressionNode makeOperation(CharSequence token, ExpressionNode lhs, ExpressionNode rhs) {
        OperatorExpression op = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition(token);
        ExpressionNode node = expressionNodePool.next().of(OPERATION, op.operator.token, op.precedence, 0);
        node.paramCount = 2;
        node.lhs = lhs;
        node.rhs = rhs;
        return node;
    }

    /**
     * Model index of the outermost master-nulling join after the master table at {@code tableIndex}
     * in model order, or -1. Used during {@code analyseEquals}, before the execution order exists.
     * O(1) read of the {@link #precomputeNullingJoinAnchors} result.
     */
    private int masterNullingJoinIndex(int tableIndex) {
        return nullingAnchorByModelPos.getQuick(tableIndex);
    }

    /**
     * Execution-order counterpart of {@link #masterNullingJoinIndex}: model index of the last
     * master-nulling join after the master table at {@code tableIndex}, or -1. Anchoring in
     * execution order avoids a homogenized CROSS join that {@code doReorderTables} appended out of
     * model order (which would fail to compile or leak NULL rows). Falls back to model order when
     * the execution order is not a full permutation.
     */
    private int masterNullingJoinIndexInOrder(int tableIndex) {
        return nullingAnchorByModelPos.getQuick(tableIndex);
    }

    /**
     * Checks if a token matches a column name, handling qualified names.
     * "ts" matches "ts", and "v.ts" also matches "ts" (suffix after last dot).
     */
    private boolean matchesColumnName(CharSequence token, CharSequence columnName) {
        if (Chars.equalsIgnoreCase(token, columnName)) {
            return true;
        }
        // Check if token is qualified (contains a dot) and the suffix matches
        int dotIndex = Chars.lastIndexOf(token, 0, token.length(), '.');
        if (dotIndex >= 0 && dotIndex < token.length() - 1) {
            CharSequence suffix = token.subSequence(dotIndex + 1, token.length());
            return Chars.equalsIgnoreCase(suffix, columnName);
        }
        return false;
    }

    private boolean materializeLateralCountCarrier(IQueryModel sourceModel, IQueryModel carrierModel, ExpressionNode guard) throws SqlException {
        if (lateralCountTemplateMap.size() == 0) {
            return false;
        }
        boolean hasMaterializedCount = false;
        ObjList<QueryColumn> columns = sourceModel.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn sourceColumn = columns.getQuick(i);
            ExpressionNode template = lateralCountTemplateMap.get(sourceColumn.getAlias());
            ExpressionNode ast = template != null
                    ? guardedLateralCountTemplate(template, guard)
                    : expressionNodePool.next().of(LITERAL, sourceColumn.getAlias(), 0, 0);
            QueryColumn carrierColumn = queryColumnPool.next().of(
                    sourceColumn.getAlias(),
                    ast,
                    sourceColumn.isIncludeIntoWildcard(),
                    sourceColumn.getColumnType()
            );
            carrierColumn.setGenerated(sourceColumn.isGenerated());
            carrierModel.addBottomUpColumn(carrierColumn);
            if (template != null) {
                // collectColumnRefCount() treats a same-named child column as the target of a
                // model's own WHERE reference. The lateral carrier deliberately replaces that
                // child value with its guarded projection under the same alias, so account for
                // those references here and let parent references add to the same normal count.
                carrierModel.incrementColumnRefCount(
                        sourceColumn.getAlias(),
                        lateralCountCarrierRefCounts.get(sourceColumn.getAlias())
                );
                carrierModel.replaceColumnNameMap(sourceColumn.getAlias(), ast.token, sourceColumn.getAlias());
            }
            hasMaterializedCount |= template != null;
        }
        lateralCountCarrierRefCounts.clear();
        lateralCountTemplateMap.clear();
        return hasMaterializedCount;
    }

    private void mergeConstIntoPostJoinWhereClause(IQueryModel model) {
        ExpressionNode constWhere = model.getConstWhereClause();
        if (constWhere == null) {
            return;
        }
        boolean legacy = configuration.getCairoSqlLegacyOperatorPrecedence();
        ExpressionNode compileTimeTerms = null;
        ExpressionNode runtimeTerms = null;
        // Flatten the AND-tree and classify each conjunct.
        tempExprs.clear();
        extractAndTerms(constWhere, tempExprs);
        for (int i = 0, n = tempExprs.size(); i < n; i++) {
            ExpressionNode term = tempExprs.getQuick(i);
            if (isCompileTimeConstant(term)) {
                compileTimeTerms = concatFilters(legacy, expressionNodePool, compileTimeTerms, term);
            } else {
                runtimeTerms = concatFilters(legacy, expressionNodePool, runtimeTerms, term);
            }
        }
        if (isHorizonJoin(model)) {
            // A HORIZON JOIN folds its aggregate into the join factory, so the constant-fold path in
            // generateJoins must not short-circuit the whole factory to an empty table on a compile-time
            // constant-FALSE term: a non-keyed aggregate must still emit its single null-aggregate row.
            // Anchor every const term (compile-time and runtime) on the master's WHERE clause instead,
            // exactly where assignFilters routes every other master-only HORIZON JOIN predicate. A const
            // term references no columns and the master is never NULL-extended, so a master filter is
            // equivalent to a post-join filter; the constant-FALSE master then empties via generateFilter,
            // and the non-keyed aggregate emits its row while the keyed aggregate emits none. The offset
            // pseudo-table and slave models reject any WHERE clause (validateHorizonJoinFilter), so the
            // master is the only valid anchor; leaving compile-time terms on constWhereClause would route
            // them back through the empty-table short-circuit.
            ExpressionNode constTerms = compileTimeTerms;
            if (runtimeTerms != null) {
                constTerms = concatFilters(legacy, expressionNodePool, constTerms, runtimeTerms);
            }
            model.setConstWhereClause(null);
            if (constTerms != null) {
                IQueryModel masterModel = model.getJoinModels().getQuick(0);
                masterModel.setWhereClause(concatFilters(
                        legacy,
                        expressionNodePool,
                        masterModel.getWhereClause(),
                        constTerms
                ));
            }
            return;
        }
        model.setConstWhereClause(compileTimeTerms);
        if (runtimeTerms != null) {
            IntList ordered = model.getOrderedJoinModels();
            int lastIndex = ordered.getQuick(ordered.size() - 1);
            IQueryModel lastModel = model.getJoinModels().getQuick(lastIndex);
            lastModel.setPostJoinWhereClause(concatFilters(
                    legacy,
                    expressionNodePool,
                    lastModel.getPostJoinWhereClause(),
                    runtimeTerms
            ));
        }
    }

    private JoinContext mergeContexts(IQueryModel parent, JoinContext a, JoinContext b) {
        assert a.slaveIndex == b.slaveIndex;

        deletedContexts.clear();
        JoinContext r = contextPool.next();
        // check if we are merging a.x = b.x to a.y = b.y
        // or a.x = b.x to a.x = b.y, e.g., one of the columns in the same table
        for (int i = 0, n = b.aNames.size(); i < n; i++) {
            CharSequence ban = b.aNames.getQuick(i);
            int bai = b.aIndexes.getQuick(i);
            ExpressionNode bao = b.aNodes.getQuick(i);

            CharSequence bbn = b.bNames.getQuick(i);
            int bbi = b.bIndexes.getQuick(i);
            ExpressionNode bbo = b.bNodes.getQuick(i);

            for (int k = 0, z = a.aNames.size(); k < z; k++) {
                final CharSequence aan = a.aNames.getQuick(k);
                final int aai = a.aIndexes.getQuick(k);
                final ExpressionNode aao = a.aNodes.getQuick(k);
                final CharSequence abn = a.bNames.getQuick(k);
                final int abi = a.bIndexes.getQuick(k);
                final ExpressionNode abo = a.bNodes.getQuick(k);

                if (aai == bai && Chars.equals(aan, ban)) {
                    // a.x = ?.x
                    //  |     ?
                    // a.x = ?.y
                    addFilterOrEmitJoin(parent, k, abi, abn, abo, bbi, bbn, bbo);
                    break;
                } else if (abi == bai && Chars.equals(abn, ban)) {
                    // a.y = b.x
                    //    /
                    // b.x = a.x
                    addFilterOrEmitJoin(parent, k, aai, aan, aao, bbi, bbn, bbo);
                    break;
                } else if (aai == bbi && Chars.equals(aan, bbn)) {
                    // a.x = b.x
                    //     \
                    // b.y = a.x
                    addFilterOrEmitJoin(parent, k, abi, abn, abo, bai, ban, bao);
                    break;
                } else if (abi == bbi && Chars.equals(abn, bbn)) {
                    // a.x = b.x
                    //        |
                    // a.y = b.x
                    addFilterOrEmitJoin(parent, k, aai, aan, aao, bai, ban, bao);
                    break;
                }
            }
            r.aIndexes.add(bai);
            r.aNames.add(ban);
            r.aNodes.add(bao);
            r.bIndexes.add(bbi);
            r.bNames.add(bbn);
            r.bNodes.add(bbo);
            int max = Math.max(bai, bbi);
            int min = Math.min(bai, bbi);
            r.slaveIndex = max;
            r.parents.add(min);
            linkDependencies(parent, min, max);
        }

        // add remaining a nodes
        for (int i = 0, n = a.aNames.size(); i < n; i++) {
            int aai, abi, min, max;

            aai = a.aIndexes.getQuick(i);
            abi = a.bIndexes.getQuick(i);

            if (aai < abi) {
                min = aai;
                max = abi;
            } else {
                min = abi;
                max = aai;
            }

            if (deletedContexts.contains(i)) {
                if (r.parents.excludes(min)) {
                    unlinkDependencies(parent, min, max);
                }
            } else {
                r.aNames.add(a.aNames.getQuick(i));
                r.bNames.add(a.bNames.getQuick(i));
                r.aIndexes.add(aai);
                r.bIndexes.add(abi);
                r.aNodes.add(a.aNodes.getQuick(i));
                r.bNodes.add(a.bNodes.getQuick(i));

                r.parents.add(min);
                r.slaveIndex = max;
                linkDependencies(parent, min, max);
            }
        }
        return r;
    }

    private void mergeWindowSpec(WindowExpression child, WindowExpression base) {
        // SQL standard merge rules:
        // PARTITION BY: child must not have its own (enforced by parser) — copy from base
        if (child.getPartitionBy().size() == 0 && base.getPartitionBy().size() > 0) {
            for (int i = 0, n = base.getPartitionBy().size(); i < n; i++) {
                child.getPartitionBy().add(ExpressionNode.deepClone(expressionNodePool, base.getPartitionBy().getQuick(i)));
            }
        }
        // ORDER BY: if child has ORDER BY, use child's; otherwise copy from base
        if (child.getOrderBy().size() == 0 && base.getOrderBy().size() > 0) {
            for (int i = 0, n = base.getOrderBy().size(); i < n; i++) {
                child.getOrderBy().add(ExpressionNode.deepClone(expressionNodePool, base.getOrderBy().getQuick(i)));
            }
            child.getOrderByDirection().addAll(base.getOrderByDirection());
        }
        // Frame: if child has a non-default frame, use child's; otherwise copy from base
        if (!child.isNonDefaultFrame() && base.isNonDefaultFrame()) {
            child.setFramingMode(base.getFramingMode());
            child.setRowsLo(base.getRowsLo());
            child.setRowsLoExpr(
                    ExpressionNode.deepClone(expressionNodePool, base.getRowsLoExpr()),
                    base.getRowsLoExprPos()
            );
            child.setRowsLoExprTimeUnit(base.getRowsLoExprTimeUnit());
            child.setRowsLoKind(base.getRowsLoKind(), base.getRowsLoKindPos());
            child.setRowsHi(base.getRowsHi());
            child.setRowsHiExpr(
                    ExpressionNode.deepClone(expressionNodePool, base.getRowsHiExpr()),
                    base.getRowsHiExprPos()
            );
            child.setRowsHiExprTimeUnit(base.getRowsHiExprTimeUnit());
            child.setRowsHiKind(base.getRowsHiKind(), base.getRowsHiKindPos());
            child.setExclusionKind(base.getExclusionKind(), base.getExclusionKindPos());
        }
    }

    private int modelOnJoinIndexAfterNullingBoundary(ExpressionNode node) {
        for (int i = 0, n = tempExprs.size(); i < n; i++) {
            if (tempExprs.getQuick(i) == node) {
                final int sourceIndex = tempIntList.getQuick(2 * i);
                if (isNullingExecOrderValid) {
                    final int boundaryModelIndex = nullingAnchorByExecPos.getQuick(nullingExecPosByModel.getQuick(sourceIndex));
                    final int boundaryExecPos = boundaryModelIndex > -1
                            ? nullingExecPosByModel.getQuick(boundaryModelIndex)
                            : -1;
                    return boundaryExecPos >= 0
                            && boundaryExecPos < nullingExecPosByModel.getQuick(tempIntList.getQuick(2 * i + 1))
                            ? tempIntList.getQuick(2 * i + 1)
                            : -1;
                }
                // A partial order cannot place a possible boundary relative to the INNER origin.
                // Origin placement is conservative and preserves the predicate's SQL semantics.
                return masterNullingJoinIndex(sourceIndex) >= 0 || hasNonEquiNullingJoin
                        ? tempIntList.getQuick(2 * i + 1)
                        : -1;
            }
        }
        return -1;
    }

    private JoinContext moveClauses(IQueryModel parent, JoinContext from, JoinContext to, IntList positions) {
        int p = 0;
        int m = positions.size();

        JoinContext result = contextPool.next();
        result.slaveIndex = from.slaveIndex;

        for (int i = 0, n = from.aIndexes.size(); i < n; i++) {
            // logically, those clauses we move away from "from" context
            // should no longer exist in "from", but instead of implementing
            // "delete" function, which would be manipulating an underlying array
            // on every invocation; we copy retained clauses to new context,
            // which is "result".
            // hence, whenever it exists in "positions" we copy clause to "to"
            // otherwise copy to "result"
            JoinContext t;
            if (p < m && i == positions.getQuick(p)) {
                t = to;
                p++;
            } else {
                t = result;
            }
            int ai = from.aIndexes.getQuick(i);
            int bi = from.bIndexes.getQuick(i);
            t.aIndexes.add(ai);
            t.aNames.add(from.aNames.getQuick(i));
            t.aNodes.add(from.aNodes.getQuick(i));
            t.bIndexes.add(bi);
            t.bNames.add(from.bNames.getQuick(i));
            t.bNodes.add(from.bNodes.getQuick(i));

            // either ai or bi is definitely belongs to this context
            if (ai != t.slaveIndex) {
                t.parents.add(ai);
                linkDependencies(parent, ai, bi);
            } else {
                t.parents.add(bi);
                linkDependencies(parent, bi, ai);
            }
        }

        return result;
    }

    private IQueryModel moveOrderByFunctionsIntoOuterSelect(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return model;
        }
        // at this point order by should be on the nested model of this model :)
        IQueryModel unionModel = model.getUnionModel();
        if (unionModel != null) {
            IQueryModel newUnion = moveOrderByFunctionsIntoOuterSelect(unionModel);
            model.setUnionModel(newUnion);
        }

        IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            for (int jm = 0, jmn = nested.getJoinModels().size(); jm < jmn; jm++) {
                IQueryModel joinModel = nested.getJoinModels().getQuick(jm);
                if (joinModel != nested && joinModel.getNestedModel() != null) {
                    IQueryModel oldJmNested = joinModel.getNestedModel();
                    joinModel.setNestedModel(moveOrderByFunctionsIntoOuterSelect(oldJmNested));
                }
            }

            IQueryModel nestedNested = nested.getNestedModel();
            if (nestedNested != null) {
                nested.setNestedModel(moveOrderByFunctionsIntoOuterSelect(nestedNested));
            }

            final ObjList<ExpressionNode> orderBy = nested.getOrderBy();
            final int n = orderBy.size();
            boolean moved = false;
            for (int i = 0; i < n; i++) {
                ExpressionNode node = orderBy.getQuick(i);
                if (node.type == FUNCTION || node.type == OPERATION) {
                    var qc = findQueryColumnByAst(model.getBottomUpColumns(), node);
                    if (qc == null) {
                        // add this function to bottom-up columns and replace this expression with index
                        CharSequence alias = SqlUtil.createColumnAlias(
                                characterStore,
                                node.token,
                                Chars.indexOfLastUnquoted(node.token, '.'),
                                model.getAliasToColumnMap(),
                                model.getAliasSequenceMap(),
                                true
                        );
                        qc = queryColumnPool.next().of(
                                alias,
                                node,
                                false
                        );
                        model.getAliasToColumnMap().put(alias, qc);
                        model.getBottomUpColumns().add(qc);
                        moved = true;
                    }
                    // on "else" branch, when order by expression matched projection
                    // we can just replace order by with projection alias without having to
                    // add an extra model
                    orderBy.setQuick(i, nextLiteral(qc.getAlias()));
                }
            }

            if (moved) {
                return replaceAndTransferDependents(model, wrapWithSelectWildcard(model));
            }
        }
        return model;
    }

    private void moveTimestampToChooseModel(IQueryModel model) {
        if (!model.isOptimisable()) {
            return;
        }
        IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            moveTimestampToChooseModel(nested);
            ExpressionNode timestamp = nested.getTimestamp();
            if (
                    timestamp != null
                            && nested.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                            && nested.getTableName() == null
                            && nested.getTableNameFunction() == null
                            && nested.getLatestBy().size() == 0
            ) {
                final boolean isExplicitTimestamp = nested.isExplicitTimestamp();
                // The branch needs its designation before a temporal join. Also hoist it for
                // consumers above joins such as SPLICE, which drop timestamp metadata. Qualify
                // the hoisted reference so same-named slave columns cannot change its binding.
                if (nested.getJoinModels().size() > 1 && sinkTimestampClauseIntoJoinBranch(nested)) {
                    final IQueryModel branch = skipNoneTypeModels(nested.getNestedModel());
                    final ObjList<QueryColumn> branchColumns = branch.getBottomUpColumns();
                    for (int i = 0, n = branchColumns.size(); i < n; i++) {
                        final CharSequence alias = branchColumns.getQuick(i).getAlias();
                        if (Chars.equalsIgnoreCase(alias, timestamp.token)
                                || Chars.equalsIgnoreCase(SqlUtil.toColumnName(alias), timestamp.token)) {
                            // Preserve the output alias's protective quotes, e.g. s."clock.ts".
                            final ExpressionNode timestampAlias = nextLiteral(alias, timestamp.position);
                            timestampAlias.isTimestampOrderInherited = timestamp.isTimestampOrderInherited;
                            timestamp = timestampAlias;
                            break;
                        }
                    }
                    // Create a new expression; the branch or a shared CTE still owns the original.
                    timestamp = makeModelAlias(setAndGetModelAlias(nested), timestamp);
                }
                model.setTimestamp(timestamp);
                model.setExplicitTimestamp(isExplicitTimestamp);
                if (!nested.hasSharedRefs()) {
                    nested.setTimestamp(null);
                    nested.setExplicitTimestamp(false);
                }
            }
        }

        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        if (joinModels.size() > 1) {
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                moveTimestampToChooseModel(joinModels.getQuick(i));
            }
        }

        nested = model.getUnionModel();
        if (nested != null) {
            moveTimestampToChooseModel(nested);
        }
    }

    private void moveWhereInsideSubQueries(IQueryModel model, SqlExecutionContext sqlExecutionContext) throws SqlException {
        hasOptimiserAndOffsets = false;
        // Validate the original pipeline once, before this pass splits or moves any conjuncts.
        moveWhereInsideSubQueries(model, sqlExecutionContext, getLatestKeySelector(model, sqlExecutionContext));
    }

    private void moveWhereInsideSubQueries(
            IQueryModel model,
            SqlExecutionContext sqlExecutionContext,
            ExpressionNode latestKeySelector
    ) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        if (model.isExpiryWindowBarrier()) {
            pushExpiryPartitionFiltersBelowWindow(model);
        }
        if (
                model.getSelectModelType() != IQueryModel.SELECT_MODEL_DISTINCT
                        // in theory, we could push down predicates as long as they align with ALL partition by clauses
                        // and remove whole partition(s)
                        && model.getSelectModelType() != IQueryModel.SELECT_MODEL_WINDOW
                        // don't push predicates into HORIZON JOIN models because offset pseudo-table filters
                        // (e.g. PIVOT-generated IN filters) would end up on the synthetic offset model, which
                        // is not supported; instead, let generateFilter apply them as a post-filter
                        && model.getSelectModelType() != IQueryModel.SELECT_MODEL_HORIZON_JOIN
        ) {
            model.getParsedWhere().clear();
            final ObjList<ExpressionNode> nodes = model.parseWhereClause();
            model.setWhereClause(null);

            final int n = nodes.size();
            if (n > 0) {
                // refresh the per-level anchors; this traversal is separate from optimiseJoins
                precomputeNullingJoinAnchors(model);
                for (int i = 0; i < n; i++) {
                    final ExpressionNode node = nodes.getQuick(i);
                    // collect table references this where clause element
                    literalCollectorAIndexes.clear();
                    literalCollectorANames.clear();
                    literalCollector.withModel(model);
                    literalCollector.resetCounts();
                    traversalAlgo.traverse(node, literalCollector.lhs());

                    tempIntList.clear();
                    for (int j = 0; j < literalCollectorAIndexes.size(); j++) {
                        int tableExpressionReference = literalCollectorAIndexes.get(j);
                        int position = tempIntList.binarySearchUniqueList(tableExpressionReference);
                        if (position < 0) {
                            tempIntList.insert(-(position + 1), tableExpressionReference);
                        }
                    }

                    int distinctIndexes = tempIntList.size();

                    // at this point, we must not have constant conditions in where clause
                    // this could be either referencing constant of a sub-query
                    if (literalCollectorAIndexes.size() == 0) {
                        // keep condition with this model
                        addWhereNode(model, node);
                        continue;
                    } else if (distinctIndexes > 1) {
                        // A multi-table WHERE predicate must stay above any later master-nulling join
                        // that NULL-extends a referenced table; anchoring at the highest referenced
                        // model index would leak its NULL-master rows. Re-anchor in execution order.
                        // An ON conjunct gates its own join, which runs first, so it stays put.
                        int anchorIndex = tempIntList.get(distinctIndexes - 1);
                        if (!node.innerPredicate) {
                            final int nullingIndex = lastNullingJoinAfterReferencedTables(tempIntList);
                            if (nullingIndex > -1) {
                                anchorIndex = nullingIndex;
                            }
                        }
                        final IQueryModel m = model.getJoinModels().get(anchorIndex);
                        m.setPostJoinWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, m.getPostJoinWhereClause(), nodes.getQuick(i)));
                        continue;
                    }

                    // by now all where clause must reference single table only and all column references have to be valid,
                    // they would have been rewritten and validated as join analysis stage
                    final int tableIndex = literalCollectorAIndexes.get(0);
                    final IQueryModel parent = model.getJoinModels().getQuick(tableIndex);

                    // Do not move where clauses inside outer join models because that'd change result,
                    // except into the preserved right side of a RIGHT OUTER join
                    int joinType = parent.getJoinType();
                    if (tableIndex > 0 && !isWherePushableBelowJoin(joinType, node)) {
                        // A WHERE predicate on a barrier-joined table must still stay above a LATER
                        // master-nulling join that NULL-extends that table; anchoring at the table's
                        // own barrier join would leak the downstream NULL-master rows. An ON conjunct
                        // gates its own join, which runs first, so it pushes as usual.
                        final int nullingJoinIndex = node.innerPredicate ? -1 : masterNullingJoinIndexInOrder(tableIndex);
                        final int anchorIndex = nullingJoinIndex >= 0 ? nullingJoinIndex : tableIndex;
                        final IQueryModel joinModel = model.getJoinModels().getQuick(anchorIndex);
                        joinModel.setPostJoinWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, joinModel.getPostJoinWhereClause(), node));
                        continue;
                    }

                    // A master WHERE predicate (not an inner-join ON conjunct that was pushed here)
                    // must stay post-join when a downstream nulling join NULL-extends the master;
                    // anchor it in execution order so a later nulling join cannot re-leak NULL rows.
                    final int nullingJoinIndex = node.innerPredicate ? -1 : masterNullingJoinIndexInOrder(tableIndex);
                    if (nullingJoinIndex >= 0) {
                        addPostJoinWhereClause(model.getJoinModels().getQuick(nullingJoinIndex), node);
                        continue;
                    }

                    final IQueryModel nested = parent.getNestedModel();

                    // Detect if the parent's timestamp column is derived from a dateadd expression
                    // on the nested model's timestamp. This enables timestamp predicate pushdown with offset.
                    if (nested != null && nested.isOptimisable() && !parent.hasTimestampOffset()) {
                        detectTimestampOffset(parent, nested);
                    }

                    if (nested != null && nested.isOptimisable() && !nested.hasSharedRefs() && nested.getUnionModel() != null) {
                        // try pushing into each union branch; keep at parent only if some branch wasn't covered
                        if (!tryPushFilterIntoSetOperationBranches(node, parent, nested)) {
                            addWhereNode(parent, node);
                        }
                    } else if (nested == null
                            || !nested.isOptimisable()
                            || nested.hasSharedRefs()
                            || (nested.getLatestBy().size() > 0 && node != latestKeySelector)
                            || nested.getLimitLo() != null
                            || nested.getLimitHi() != null
                            // Preserve the lone internal keep predicate for row-selecting fusion.
                            // Outer predicates filter the selected rows at the parent instead.
                            || isSubsampleKeepFilter(nested)
                            || (nested.hasGroupingSets() && !isRepeatableGroupingSetsPredicate(node))
                            || !isGroupingSetsPushdownSafe(nested, node, parent.getAliasToColumnNameMap())
                            || (nested.getSampleBy() != null && !canPushToSampleBy(nested, literalCollectorANames))
                    ) {
                        // there is no nested model for this table, keep where clause element with this model
                        addWhereNode(parent, node);
                    } else {
                        // now that we have identified sub-query we have to rewrite our where clause
                        // to potentially replace all column references with actual literals used inside
                        // sub-query, for example:
                        // (select a x, b from T) where x = 10
                        // we can't move "x" inside sub-query because it is not a field.
                        // Instead, we have to translate "x" to actual column expression, which is "a":
                        // select a x, b from T where a = 10

                        // because we are rewriting SqlNode in-place we need to make sure that
                        // none of expression literals reference non-literals in nested query, e.g.
                        // (select a+b x from T) where x > 10
                        // does not warrant inlining of "x > 10" because "x" is not a column
                        //
                        // at this step we would throw exception if one of our literals hits non-literal
                        // in sub-query

                        try {
                            final boolean isLatestKeyPushdown = node == latestKeySelector && nested.getLatestBy().size() > 0;
                            final ExpressionNode pushedNode = isLatestKeyPushdown
                                    ? deepClone(expressionNodePool, node)
                                    : node;
                            traversalAlgo.traverse(pushedNode, literalCheckingVisitor.of(parent.getAliasToColumnMap()));

                            // go ahead and rewrite expression
                            traversalAlgo.traverse(pushedNode, literalRewritingVisitor.of(parent.getAliasToColumnNameMap()));

                            // whenever nested model has explicitly defined columns it must also
                            // have its own nested model, where we assign new "where" clauses
                            if (isLatestKeyPushdown && SqlUtil.getEqualsOrColumn(pushedNode, sqlNodeStack) != null) {
                                SqlUtil.rewriteEqualsOrToIn(pushedNode, sqlNodeStack);
                            }
                            pushedNode.innerPredicate = false;
                            addWhereNode(nested, pushedNode);
                            // the predicate just landed on a nested join sub-query whose join
                            // optimisation already ran, so re-derive transitive constant filters to
                            // let the constant reach the slave scans (e.g. a view wrapping LEFT JOINs)
                            deriveTransitiveFiltersFromPushedPredicate(nested, pushedNode, sqlExecutionContext);
                            // we do not have to deal with "union" models here
                            // because "where" clause is made to apply to the result of the union
                        } catch (NonLiteralException ignore) {
                            // Check if this is a timestamp predicate on a model with timestamp offset.
                            // If so, we can still push it down by wrapping it in and_offset.
                            // But only if the predicate references only the timestamp alias.
                            CharSequence timestampCol = getTimestampColumnForPushdown(parent);
                            if (parent.hasTimestampOffset()
                                    && isTimestampPredicate(node, parent)
                                    && referencesOnlyTimestampAlias(node, parent)
                                    && isStaticTimestampPredicate(node)
                                    && !containsDisallowedFunction(node, timestampCol)) {
                                // Rewrite column references from virtual timestamp to source column
                                rewriteTimestampColumnForOffset(node, parent);
                                // Wrap in and_offset and push to nested model
                                ExpressionNode wrapped = wrapInAndOffset(node, parent);
                                addWhereNode(nested, wrapped);
                            } else {
                                // keep node where it is
                                addWhereNode(parent, node);
                            }
                        }
                    }
                }
                model.getParsedWhere().clear();
            }
        }

        IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            moveWhereInsideSubQueries(nested, sqlExecutionContext, latestKeySelector);
        }

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, m = joinModels.size(); i < m; i++) {
            nested = joinModels.getQuick(i);
            if (nested != model) {
                moveWhereInsideSubQueries(nested, sqlExecutionContext, null);
            }
        }

        nested = model.getUnionModel();
        if (nested != null) {
            moveWhereInsideSubQueries(nested, sqlExecutionContext, null);
        }
    }

    private ExpressionNode cloneExpiryPartitionPredicate(ExpressionNode node, ExpressionNode semanticKey) {
        final ExpressionNode clone = ExpressionNode.deepClone(expressionNodePool, node);
        if (sameExpirySemanticExpression(node.lhs, semanticKey)) {
            clone.lhs = ExpressionNode.deepClone(expressionNodePool, semanticKey);
        } else {
            clone.rhs = ExpressionNode.deepClone(expressionNodePool, semanticKey);
        }
        return clone;
    }

    private int expiryPartitionKeyIndex(ExpressionNode node, ObjList<ExpressionNode> semanticKeys) {
        if (node.type != OPERATION || !Chars.equals(node.token, "=") || node.paramCount != 2) {
            return -1;
        }
        final boolean isLhsValue = isExpiryPartitionValue(node.lhs);
        final boolean isRhsValue = isExpiryPartitionValue(node.rhs);
        if (isLhsValue == isRhsValue) {
            return -1;
        }
        final ExpressionNode expression = isLhsValue ? node.rhs : node.lhs;
        for (int i = 0, n = semanticKeys.size(); i < n; i++) {
            if (sameExpirySemanticExpression(expression, semanticKeys.getQuick(i))) {
                return i;
            }
        }
        return -1;
    }

    private IQueryModel findExpiryWindowInput(IQueryModel barrier) {
        IQueryModel current = barrier;
        IQueryModel tableModel = null;
        while (current != null) {
            if (current.getUnionModel() != null || current.getJoinModels().size() > 1) {
                return null;
            }
            if (current.getTableNameExpr() != null) {
                tableModel = current;
            }
            current = current.getNestedModel();
        }
        return tableModel;
    }

    private static boolean isExpiryPartitionValue(ExpressionNode node) {
        return node != null && (node.type == CONSTANT || node.type == BIND_VARIABLE);
    }

    /**
     * Clones a caller predicate below the synthetic expiry window only when every semantic partition key has
     * an equality constraint to a constant (including NULL) or bind variable. The original predicates stay
     * outside the window, preserving the public filter semantics. Exact expression trees qualify; a single
     * table qualifier may be omitted or added by alias rewriting, but two different qualifiers never match.
     *
     * <p>OR predicates, ranges, IN lists, column-to-column/join predicates, partially constrained composite
     * keys, global windows, shared CTE inputs, unions, and ambiguous nested joins stay whole-view. Raw policies
     * expose semantic keys only when every window expression has the same non-empty PARTITION BY list.</p>
     */
    private void pushExpiryPartitionFiltersBelowWindow(IQueryModel model) {
        final IQueryModel windowInput = findExpiryWindowInput(model);
        final ObjList<ExpressionNode> semanticKeys = model.getExpiryWindowPartitionBy();
        if (windowInput == null || windowInput.hasSharedRefs() || semanticKeys.size() == 0 || model.getWhereClause() == null) {
            return;
        }

        final ObjList<ExpressionNode> predicates = model.parseWhereClause();
        tempExprs.clear();
        tempIntHashSet.clear();
        for (int i = 0, n = predicates.size(); i < n; i++) {
            final ExpressionNode predicate = predicates.getQuick(i);
            final int keyIndex = expiryPartitionKeyIndex(predicate, semanticKeys);
            if (keyIndex > -1) {
                tempExprs.add(predicate);
                tempIntHashSet.add(keyIndex);
            }
        }

        if (tempIntHashSet.size() == semanticKeys.size()) {
            for (int i = 0, n = tempExprs.size(); i < n; i++) {
                final ExpressionNode predicate = tempExprs.getQuick(i);
                final int keyIndex = expiryPartitionKeyIndex(predicate, semanticKeys);
                addWhereNode(windowInput, cloneExpiryPartitionPredicate(predicate, semanticKeys.getQuick(keyIndex)));
            }
        }
        predicates.clear();
    }

    private static boolean sameExpirySemanticExpression(ExpressionNode a, ExpressionNode b) {
        if (a == null || b == null || a.type != b.type || a.paramCount != b.paramCount) {
            return false;
        }
        if (a.type == LITERAL) {
            if (!sameExpirySemanticLiteral(a.token, b.token)) {
                return false;
            }
        } else if (a.type == FUNCTION) {
            if (!Chars.equalsIgnoreCase(a.token, b.token)) {
                return false;
            }
        } else if (!Chars.equals(a.token, b.token)) {
            return false;
        }
        if (a.args.size() != b.args.size()) {
            return false;
        }
        if (a.args.size() < 3) {
            return sameExpirySemanticExpressionNullable(a.lhs, b.lhs)
                    && sameExpirySemanticExpressionNullable(a.rhs, b.rhs);
        }
        for (int i = 0, n = a.args.size(); i < n; i++) {
            if (!sameExpirySemanticExpression(a.args.getQuick(i), b.args.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameExpirySemanticExpressionNullable(ExpressionNode a, ExpressionNode b) {
        return a == null ? b == null : b != null && sameExpirySemanticExpression(a, b);
    }

    private static boolean sameExpirySemanticLiteral(CharSequence a, CharSequence b) {
        if (Chars.equalsIgnoreCase(a, b)) {
            return true;
        }
        final int aDot = Chars.indexOfLastUnquoted(a, '.');
        final int bDot = Chars.indexOfLastUnquoted(b, '.');
        if (aDot > -1 && bDot > -1) {
            return false;
        }
        if (aDot > -1) {
            return Chars.equalsIgnoreCase(b, a, aDot + 1, a.length());
        }
        return bDot > -1 && Chars.equalsIgnoreCase(a, b, bDot + 1, b.length());
    }

    private ExpressionNode negate(ExpressionNode node) {
        final ExpressionNode n = expressionNodePool.next();
        n.token = "not";
        n.paramCount = 1;
        n.rhs = node;
        n.type = OPERATION;
        return n;
    }

    // The order optimiseOrderBy() requires of the models a model reads, given the order required of the model, see
    // requiredOrderByMnemonic(). It changes nothing: optimiseOrderBy() drops the ORDER BY of a model whose order
    // nothing requires.
    private int nestedOrderByMnemonic(IQueryModel model, int requiredOrderByMnemonic) {
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        final int n = columns.size();
        int orderByMnemonic;

        // determine if ordering is required
        switch (requiredOrderByMnemonic) {
            case OrderByMnemonic.ORDER_BY_UNKNOWN:
                // we have sample by, so expect sub-query has to be ordered
                if (model.getOrderBy().size() > 0 && model.getSampleBy() == null) {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_INVARIANT;
                } else {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
                }
                if (model.getSampleBy() == null && orderByMnemonic != OrderByMnemonic.ORDER_BY_INVARIANT) {
                    for (int i = 0; i < n; i++) {
                        QueryColumn col = columns.getQuick(i);
                        if (hasGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), col.getAst())) {
                            orderByMnemonic = OrderByMnemonic.ORDER_BY_INVARIANT;
                            break;
                        }
                    }
                }
                break;
            case OrderByMnemonic.ORDER_BY_REQUIRED:
                // parent requires order
                // if this model forces ordering - sub-query ordering is not needed
                if (model.getOrderBy().size() > 0) {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_INVARIANT;
                } else {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
                }
                break;
            default:
                // sub-query ordering is not needed, unless sample by needs it
                if (model.getSampleBy() != null) {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
                } else {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_INVARIANT;
                }
                break;
        }

        // some aggregate functions (e.g. first()) rely on the rows being properly ordered to return the correct result
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY) {
            for (int i = 0; i < n && orderByMnemonic != OrderByMnemonic.ORDER_BY_REQUIRED; i++) {
                if (hasOrderedGroupByFunc(columns.getQuick(i).getAst())) {
                    orderByMnemonic = OrderByMnemonic.ORDER_BY_REQUIRED;
                    break;
                }
            }
        }
        return orderByMnemonic;
    }

    private QueryColumn nextColumn(CharSequence name) {
        return nextColumn(name, true, 0);
    }

    private QueryColumn nextColumn(CharSequence name, boolean includeIntoWildcard, int position) {
        return SqlUtil.nextColumn(queryColumnPool, expressionNodePool, name, name, includeIntoWildcard, position);
    }

    private QueryColumn nextColumn(CharSequence alias, CharSequence column) {
        return SqlUtil.nextColumn(queryColumnPool, expressionNodePool, alias, column, true, 0);
    }

    private QueryColumn nextColumn(CharSequence alias, CharSequence column, boolean includeIntoWildcard) {
        return SqlUtil.nextColumn(queryColumnPool, expressionNodePool, alias, column, includeIntoWildcard, 0);
    }

    // A set of keptWholeSetPool for the propagation in kept-whole mode to fill.
    private IntHashSet nextKeptWholeSet() {
        return notifyKeptWholePoolListener(keptWholeSetPool.next());
    }

    private ExpressionNode nextLiteral(CharSequence token, int position) {
        return SqlUtil.nextLiteral(expressionNodePool, token, position);
    }

    private ExpressionNode nextLiteral(CharSequence token) {
        return nextLiteral(token, 0);
    }

    private boolean nonAggregateFunctionDependsOn(ExpressionNode node, ExpressionNode timestampNode) {
        if (timestampNode == null) {
            return false;
        }

        final CharSequence timestamp = timestampNode.token;
        sqlNodeStack.clear();
        while (node != null) {
            if (node.type == LITERAL && Chars.equalsIgnoreCase(node.token, timestamp)) {
                return true;
            }

            if (node.type != FUNCTION || !functionParser.getFunctionFactoryCache().isGroupBy(node.token)) {
                if (node.paramCount < 3) {
                    if (node.lhs != null) {
                        sqlNodeStack.push(node.lhs);
                    }

                    if (node.rhs != null) {
                        node = node.rhs;
                        continue;
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        sqlNodeStack.push(node.args.getQuick(i));
                    }
                    node = node.args.getQuick(0);
                    continue;
                }
            }

            if (!sqlNodeStack.isEmpty()) {
                node = this.sqlNodeStack.poll();
            } else {
                node = null;
            }
        }

        return false;
    }

    private void normalizeWindowFrame(WindowExpression ac, SqlExecutionContext sqlExecutionContext) throws SqlException {
        long rowsLo = evalNonNegativeLongConstantOrDie(functionParser, ac.getRowsLoExpr(), sqlExecutionContext);
        long rowsHi = evalNonNegativeLongConstantOrDie(functionParser, ac.getRowsHiExpr(), sqlExecutionContext);

        switch (ac.getRowsLoKind()) {
            case WindowExpression.PRECEDING:
                rowsLo = rowsLo != Long.MAX_VALUE ? -rowsLo : Long.MIN_VALUE;
                break;
            case WindowExpression.FOLLOWING:
                break;
            default:
                // CURRENT ROW
                rowsLo = 0;
                break;
        }

        switch (ac.getRowsHiKind()) {
            case WindowExpression.PRECEDING:
                if (ac.getFramingMode() == WindowExpression.FRAMING_RANGE) {
                    // Discriminate on whether the user wrote a bound at all, not on the value:
                    // evalNonNegativeLongConstantOrDie() returns Long.MAX_VALUE both for an
                    // absent expression - UNBOUNDED, which the frame start encodes as
                    // Long.MIN_VALUE - and for a literal 9223372036854775807 the user did write.
                    // Reading the value alone folds the literal onto the UNBOUNDED sentinel, and
                    // Long.MIN_VALUE is not a RANGE frame END the runtime can represent:
                    // ExpressionParser refuses UNBOUNDED PRECEDING at this end of the frame, and
                    // every RANGE family measures its high bound with Math.abs(), which returns
                    // Long.MIN_VALUE unchanged. The frame then admitted every preceding row
                    // instead of none. Negating is exact here - -Long.MAX_VALUE is
                    // Long.MIN_VALUE + 1, and Math.abs() of that is the width the user wrote.
                    rowsHi = ac.getRowsHiExpr() != null ? -rowsHi : Long.MIN_VALUE;
                } else {
                    // A ROWS frame counts rows instead of measuring time, and every bounded ROWS
                    // family sizes its ring buffer with (int) Math.abs(rowsHi), which carries no
                    // width above Integer.MAX_VALUE - 3000000000 PRECEDING reads past that buffer
                    // today and always has. Keep folding the widest width onto the sentinel here:
                    // the fold is what turns that one width into a deterministic error instead of
                    // an out-of-bounds read, and discriminating on the expression would take the
                    // error away without making any ROWS width answer correctly. Correcting the
                    // ROWS path calls for the over-int rejection that
                    // NthValueWindowFunctionFactoryHelper already applies, which rejects finite
                    // widths that compile today and so belongs to a change of its own.
                    rowsHi = rowsHi != Long.MAX_VALUE ? -rowsHi : Long.MIN_VALUE;
                }
                break;
            case WindowExpression.FOLLOWING:
                break;
            default:
                // CURRENT ROW
                rowsHi = 0;
                break;
        }

        ac.setRowsLo(rowsLo);
        ac.setRowsHi(rowsHi);
    }

    private void openReaderAndEnumerateColumns(
            SqlExecutionContext executionContext,
            IQueryModel model,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final ExpressionNode tableNameExpr = model.getTableNameExpr();

        // table name must not contain quotes by now
        final CharSequence tableName = tableNameExpr.token;
        final int tableNamePosition = tableNameExpr.position;

        int lo = 0;
        int hi = tableName.length();
        if (Chars.startsWith(tableName, IQueryModel.NO_ROWID_MARKER)) {
            lo += IQueryModel.NO_ROWID_MARKER.length();
        }

        if (lo == hi) {
            throw SqlException.$(tableNamePosition, "come on, where is the table name?");
        }

        final TableToken tableToken = executionContext.getTableTokenIfExists(tableName, lo, hi);

        int status = executionContext.getTableStatus(path, tableToken);

        // An object the principal may not see resolves exactly like a missing one, before any of
        // its columns are read, so neither the error nor a column-resolution error that would
        // follow can disclose it. The tables a view's definition names are exempt: they are
        // accessed through the view, whose own visibility SqlParser checked when it expanded the
        // view. A table a caller substitutes into the view is not, see isReadThroughView().
        if (status == TableUtils.TABLE_EXISTS
                && !isReadThroughView(model, tableToken, executionContext)
                && !executionContext.getSecurityContext().isTableVisible(tableToken)) {
            status = TableUtils.TABLE_DOES_NOT_EXIST;
        }

        if (status == TableUtils.TABLE_DOES_NOT_EXIST) {
            try {
                model.getTableNameExpr().type = FUNCTION;
                parseFunctionAndEnumerateColumns(model, executionContext, sqlParserCallback);
                return;
            } catch (SqlException e) {
                if (e.isFunctionNotAllowed()) {
                    // the name is a function, one the compile may not use here, e.g. in a materialized view
                    throw e;
                }
                throw SqlException.tableDoesNotExist(tableNamePosition, tableName);
            }
        }

        if (status == TableUtils.TABLE_RESERVED) {
            throw SqlException.$(tableNamePosition, "table directory is of unknown format [table=").put(tableName).put(']');
        }

        if (model.isUpdate()) {
            assert lo == 0;
            try (TableRecordMetadata metadata = executionContext.getMetadataForWrite(tableToken, model.getMetadataVersion())) {
                enumerateColumns(model, metadata);
            } catch (CairoException e) {
                if (e.isOutOfMemory() || e.isTableDoesNotExist()) {
                    throw e;
                }
                throw SqlException.position(tableNamePosition).put(e);
            }
        } else {
            // Live views plan here too: SqlCodeGenerator reads their table through a pooled reader,
            // and _meta read from disk can run a metadata version ahead of it (TableWriter swaps
            // _meta before it rebuilds a SYMBOL column's capacity), failing every recompile.
            try (TableReader reader = executionContext.getReader(tableToken)) {
                enumerateColumns(model, reader.getMetadata());
            } catch (EntryLockedException e) {
                // Keep the SQL error contract while letting the view compiler identify a table lock.
                throw SqlException.position(tableNamePosition).put("table is locked: ").put(tableToken.getTableName()).setTableLocked(true);
            } catch (CairoException e) {
                if (e.isOutOfMemory() || e.isTableDoesNotExist()) {
                    throw e;
                }
                // Keep the SQL error contract while letting mat-view refresh identify a transient failure.
                throw SqlException.position(tableNamePosition).put(e).setTableBusy(e instanceof EntryUnavailableException);
            }
        }
    }

    private ExpressionNode optimiseBooleanNot(final ExpressionNode node, boolean reverse) {
        if (node.token != null) {
            switch (notOps.get(node.token)) {
                case NOT_OP_NOT:
                    if (reverse) {
                        return optimiseBooleanNot(node.rhs, false);
                    } else {
                        switch (node.rhs.type) {
                            case LITERAL:
                            case CONSTANT:
                                break;
                            default:
                                return optimiseBooleanNot(node.rhs, true);
                        }
                    }
                    break;
                case NOT_OP_AND:
                    if (reverse) {
                        node.token = "or";
                    }
                    node.lhs = optimiseBooleanNot(node.lhs, reverse);
                    node.rhs = optimiseBooleanNot(node.rhs, reverse);
                    break;
                case NOT_OP_OR:
                    if (reverse) {
                        node.token = "and";
                    }
                    node.lhs = optimiseBooleanNot(node.lhs, reverse);
                    node.rhs = optimiseBooleanNot(node.rhs, reverse);
                    break;
                case NOT_OP_GREATER:
                    if (reverse) {
                        node.token = "<=";
                    }
                    break;
                case NOT_OP_GREATER_EQ:
                    if (reverse) {
                        node.token = "<";
                    }
                    break;
                case NOT_OP_LESS:
                    if (reverse) {
                        node.token = ">=";
                    }
                    break;
                case NOT_OP_LESS_EQ:
                    if (reverse) {
                        node.token = ">";
                    }
                    break;
                case NOT_OP_EQUAL:
                    if (reverse) {
                        node.token = "!=";
                    }
                    break;
                case NOT_OP_NOT_EQ:
                    if (reverse) {
                        node.token = "=";
                    } else {
                        node.token = "!=";
                    }
                    break;
                default:
                    if (reverse) {
                        return negate(node);
                    }
                    break;
            }
        } else if (reverse) {
            // tokenless node, e.g. a sub-query used directly as a boolean predicate:
            // like any other non-negatable expression it must be wrapped in NOT,
            // otherwise the negation would be silently discarded
            return negate(node);
        }
        return node;
    }

    private void optimiseBooleanNot(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        ExpressionNode where = model.getWhereClause();
        // A row-expiry keep-filter is written as NOT (<predicate>) and has to stay that way: the inversion
        // below turns NOT (v < 2.0) into v >= 2.0, and both spellings are false for a NULL v, so the
        // inverted filter hides rows the policy keeps. See SqlParser.keepFilterWhereText.
        if (where != null && !model.isExpiryKeepFilter()) {
            model.setWhereClause(optimiseBooleanNot(where, false));
        }

        if (model.getNestedModel() != null) {
            optimiseBooleanNot(model.getNestedModel());
        }

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            optimiseBooleanNot(joinModels.getQuick(i));
        }

        if (model.getUnionModel() != null) {
            optimiseBooleanNot(model.getUnionModel());
        }
    }

    // viewText is true when the model belongs to the SQL of a regular view inlined into the query: the
    // model carries the view's originating name, or lies below one that does. The sub-queries optimised here
    // inherit it through optimisingViewText.
    private void optimiseExpressionModels(
            IQueryModel model,
            SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            boolean viewText
    ) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        viewText = viewText || model.getOriginatingViewNameExpr() != null;
        ObjList<ExpressionNode> expressionModels = model.getExpressionModels();
        final int n = expressionModels.size();
        if (n > 0) {
            // A table-name function in a sub-query of a view reads its argument through that view, like
            // one in the view's FROM clause, see SqlExecutionContext.isTableFunctionVisible(). The tables
            // such a sub-query reads are not affected: they are still accessed as the caller. The view is
            // decided here, where the sub-query is written, and kept on its node for later compiles.
            final ExpressionNode viewNameExpr = model.getViewNameExpr();
            final SqlExecutionContext.TableFunctionView previousView = executionContext.getTableFunctionView();
            int previousRequirementPosition = -1;
            if (viewNameExpr != null) {
                executionContext.setTableFunctionView(TableUtils.getTableFunctionView(viewNameExpr, executionContext));
                // and the functions of the sub-query surface their execution requirements at the view's name
                previousRequirementPosition = functionParser.enterExecutionRequirementPosition(viewNameExpr.position);
            }
            try {
                for (int i = 0; i < n; i++) {
                    final ExpressionNode node = expressionModels.getQuick(i);
                    // for expression models that have been converted to
                    // the joins, the query model will be set to null.
                    if (node.queryModel != null) {
                        node.tableFunctionView = executionContext.getTableFunctionView();
                        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
                        final boolean wasViewMetadataCheckDeferred = isViewMetadataCheckDeferred;
                        if (executionContext.isViewCompile() && isPivotInSubquery(model, node)) {
                            // Optimising instantiates functions too, before preparePivotForSelectSubquery
                            // opens their cursors. Reject caller-dependent ones before either can run.
                            executionContext.setViewMetadataSubquery(true);
                            isViewMetadataCheckDeferred = false;
                        } else if (wasViewMetadataSubquery) {
                            // A sub-query nested in the PIVOT IN subquery runs only if the subquery's plan
                            // keeps it, see checkDeferredViewMetadataRequirements()
                            isViewMetadataCheckDeferred = true;
                        }
                        final boolean outerViewText = optimisingViewText;
                        optimisingViewText = viewText;
                        // An ORDER BY the sub-query drops changes no read of a view, which reads the tables of the
                        // sub-query as the reader, see isOrderByCleared(). A read compiles the sub-query as a query of
                        // its own, wherever it places the view, so the sub-query keeps only the ORDER BY it needs,
                        // see setOrderByKept().
                        final boolean wasOrderByCleared = isOrderByCleared;
                        final boolean wasOrderByKept = isOrderByKept;
                        isOrderByKept = false;
                        final IQueryModel optimised;
                        try {
                            optimised = optimise(node.queryModel, executionContext, sqlParserCallback);
                        } finally {
                            optimisingViewText = outerViewText;
                            isOrderByCleared = wasOrderByCleared;
                            isOrderByKept = wasOrderByKept;
                            executionContext.setViewMetadataSubquery(wasViewMetadataSubquery);
                            isViewMetadataCheckDeferred = wasViewMetadataCheckDeferred;
                        }
                        if (optimised != node.queryModel) {
                            node.queryModel = optimised;
                        }
                    }
                }
            } finally {
                if (viewNameExpr != null) {
                    executionContext.setTableFunctionView(previousView);
                    functionParser.restoreExecutionRequirementPosition(previousRequirementPosition);
                }
            }
        }

        if (model.getNestedModel() != null) {
            optimiseExpressionModels(model.getNestedModel(), executionContext, sqlParserCallback, viewText);
        }

        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        final int m = joinModels.size();
        // as usual, we already optimised self (index=0), now optimised others
        if (m > 1) {
            for (int i = 1; i < m; i++) {
                optimiseExpressionModels(joinModels.getQuick(i), executionContext, sqlParserCallback, viewText);
            }
        }

        // call out to union models
        if (model.getUnionModel() != null) {
            optimiseExpressionModels(model.getUnionModel(), executionContext, sqlParserCallback, viewText);
        }
    }

    private void optimiseJoins(IQueryModel model, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();

        int n = joinModels.size();
        if (n > 1) {
            // the const maps are scratch state scoped to this block: processJoinConditions
            // (via analyseEquals/analyseRegex) populates them and addTransitiveFilters reads
            // them. Clear entries left behind by a previously optimised model - e.g. an
            // IN (SELECT ...) sub-query optimised by optimiseExpressionModels before this
            // model's pass - so a stale constant cannot be misattributed to a column of this
            // model's join clauses that happens to share name and join-model index.
            clearConstNameMaps();
            emittedJoinClauses = joinClausesSwap1;
            emittedJoinClauses.clear();

            // for sake of clarity, "model" model is the first in the list of
            // joinModels, e.g. joinModels.get(0) == model
            // only "model" model is allowed to have "where" clause,
            // so we can assume that "where" clauses of joinModel elements are all null (except for element 0).
            // in case one of joinModels is suburb, its entire query model will be set as
            // nestedModel, e.g. "where" clause is still null there as well

            ExpressionNode where = model.getWhereClause();

            // clear where clause of model so that
            // optimiser can assign there correct nodes

            model.setWhereClause(null);
            // seed the model-order anchors masterNullingJoinIndex reads in analyseEquals below (a
            // RIGHT/FULL OUTER not yet homogenized into a CROSS variant is master-nulling either way)
            precomputeNullingJoinAnchors(model);
            // flag a non-equi RIGHT/FULL OUTER that will reorder past later tables; masterNullingJoinIndex
            // (model order) cannot see that reorder, so analyseEquals defers single-table WHERE
            // predicates to assignFilters when this is set
            precomputeHasNonEquiNullingJoin(model);
            processJoinConditions(model, where, false, model, -1);

            for (int i = 1; i < n; i++) {
                processJoinConditions(model, joinModels.getQuick(i).getJoinCriteria(), true, joinModels.getQuick(i), i);
            }

            processEmittedJoinClauses(model);
            createImpliedDependencies(model);
            homogenizeCrossJoins(model);
            constrainJoinsAfterReorderedNullingJoins(model);
            reorderTables(model);
            assignFilters(model);
            alignJoinClauses(model);
            addTransitiveFilters(model, sqlExecutionContext);
            mergeConstIntoPostJoinWhereClause(model);
        }

        for (int i = 0; i < n; i++) {
            IQueryModel m = model.getJoinModels().getQuick(i).getNestedModel();
            if (m != null) {
                clearConstNameMaps();
                optimiseJoins(m, sqlExecutionContext);
            }

            m = model.getJoinModels().getQuick(i).getUnionModel();
            if (m != null) {
                clearConstNameMaps();
                optimiseJoins(m, sqlExecutionContext);
            }
        }
    }

    // removes redundant order by clauses from sub-queries (only those that don't force materialization of other order by clauses )
    private void optimiseOrderBy(IQueryModel model, int topLevelOrderByMnemonic) {
        optimiseOrderBy(model, topLevelOrderByMnemonic, -1);
    }

    private void optimiseOrderBy(IQueryModel model, int topLevelOrderByMnemonic, int coveredUnionSuffixOrderDirection) {
        if (!model.isOptimisable()) {
            return;
        }
        final int requiredOrderByMnemonic = requiredOrderByMnemonic(model, topLevelOrderByMnemonic);
        // sub-query ordering is not needed, but we'd like to propagate order by advice (if possible)
        if (
                requiredOrderByMnemonic == OrderByMnemonic.ORDER_BY_INVARIANT
                        && !model.hasSharedRefs()
                        && !isOrderByKept
                        && model.getOrderBy().size() > 0
        ) {
            model.getOrderBy().clear();
            isOrderByCleared = true;
        }
        int orderByMnemonic = nestedOrderByMnemonic(model, requiredOrderByMnemonic);

        ObjList<ExpressionNode> orderByAdvice = getOrderByAdvice(model, orderByMnemonic);
        IntList orderByDirectionAdvice = getOrderByAdviceDirection(model, orderByMnemonic);

        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW
                && orderByAdvice.size() == 0
                && model.getOrderBy().size() == 0
                && hasNestedUnionAll(model)) {
            final WindowExpression over = uniformWindowOrderColumn(model);
            if (over != null) {
                orderByAdvice.clear();
                orderByAdvice.add(over.getOrderBy().getQuick(0));
                final IntList overDirs = new IntList();
                overDirs.add(over.getOrderByDirection().getQuick(0));
                orderByDirectionAdvice = overDirs;
                orderByMnemonic = OrderByMnemonic.ORDER_BY_INVARIANT;
            }
        }

        restateTimestampOrderForOrderSensitiveBase(model);

        final boolean isTsOrderPushEligible = orderByDirectionAdvice.size() == 1
                && isDesignatedTimestampUnionAllBranch(model, orderByAdvice);
        final int tsOrderDirection = isTsOrderPushEligible ? orderByDirectionAdvice.getQuick(0) : -1;
        final boolean isTsOrderPushed = isTsOrderPushEligible
                && (coveredUnionSuffixOrderDirection == tsOrderDirection
                || pushTimestampOrderIntoUnionBranches(model.getUnionModel(), tsOrderDirection));

        if (
                model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW
                        && model.getOrderBy().size() > 0
                        && model.getOrderByAdvice().size() > 0
                        && model.getLimitLo() == null
        ) {
            boolean orderChanges = false;
            if (orderByAdvice.size() != model.getOrderByAdvice().size()) {
                orderChanges = true;
            } else {
                for (int i = 0, max = orderByAdvice.size(); i < max; i++) {
                    if (!orderByAdvice.getQuick(i).equals(model.getOrderBy().getQuick(i)) ||
                            orderByDirectionAdvice.getQuick(i) != model.getOrderByDirection().getQuick(i)) {
                        orderChanges = true;
                    }
                }
            }

            if (orderChanges) {
                // Set artificial limit to trigger LimitRCF use, so that parent models don't use the followedOrderByAdvice flag and skip necessary sort
                // Currently the only way to delineate order by advice is through use of factory that returns false for followedOrderByAdvice().
                // TODO: factories should provide order metadata to enable better sort-skipping
                model.setLimit(expressionNodePool.next().of(CONSTANT, LONG_MAX_VALUE_STR, Integer.MIN_VALUE, 0), null);
            }
        }

        final ObjList<IQueryModel> jm = model.getJoinModels();
        pushDownOrderByAdviceToJoinModels(model, jm, orderByMnemonic, orderByDirectionAdvice);

        final IQueryModel union = model.getUnionModel();
        if (union != null) {
            union.copyOrderByAdvice(orderByAdvice);
            union.copyOrderByDirectionAdvice(orderByDirectionAdvice);
            union.setOrderByAdviceMnemonic(orderByMnemonic);
            final int coveredDirectionForSibling = isTsOrderPushed
                    ? tsOrderDirection
                    : coveredUnionSuffixOrderDirection;
            optimiseOrderBy(
                    union,
                    isTsOrderPushed ? OrderByMnemonic.ORDER_BY_REQUIRED : orderByMnemonic,
                    coveredDirectionForSibling
            );
        }
    }

    private void parseFunctionAndEnumerateColumns(
            @NotNull IQueryModel model,
            @NotNull SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        // A function or SHOW written in a view surfaces its execution requirements at the name of the
        // view, like the functions code generation creates from the view, see SqlCodeGenerator.
        final ExpressionNode viewNameExpr = model.getViewNameExpr();
        final int previousRequirementPosition = viewNameExpr != null
                ? functionParser.enterExecutionRequirementPosition(viewNameExpr.position)
                : -1;
        // a factory created for a sub-query nested in a view's PIVOT IN subquery records what the subquery may not
        // run, rather than rejecting it, see checkDeferredViewMetadataRequirements()
        final SqlExecutionRequirements deferredRequirements = isViewMetadataCheckDeferred ? deferredRequirementsPool.next() : null;
        final SqlExecutionRequirements previousDeferredRequirements = functionParser.deferViewMetadataChecks(deferredRequirements);
        try {
            if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_SHOW) {
                final RecordCursorFactory showFactory = createShowFactory(functionParser, model, executionContext, sqlParserCallback, path);
                model.setTableNameFunction(showFactory);
                // like a table function's, owned by nothing until code generation takes it over
                tableFactoriesInFlight.add(showFactory);
                tableFactoryDeferredRequirementsInFlight.add(deferredRequirements);
                tableFactoryModelsInFlight.add(model);
            } else {
                // if we haven't initialised the model, initialise it
                if (model.getTableNameFunction() == null) {
                    final RecordCursorFactory tableFactory = TableUtils.createCursorFunction(functionParser, model, executionContext).getRecordCursorFactory();
                    model.setTableNameFunction(tableFactory);
                    tableFactoriesInFlight.add(tableFactory);
                    tableFactoryDeferredRequirementsInFlight.add(deferredRequirements);
                    tableFactoryModelsInFlight.add(model);
                }
            }
        } finally {
            functionParser.deferViewMetadataChecks(previousDeferredRequirements);
            if (viewNameExpr != null) {
                functionParser.restoreExecutionRequirementPosition(previousRequirementPosition);
            }
        }
        copyColumnsFromMetadata(model, model.getTableNameFunction().getMetadata());
    }

    // A model with no columns of its own, such as a join model that holds a sub-query, a CTE or a view, gives its
    // nested model no column when its projection is emitted, so the nested model computes every column, see
    // emitKeptWholeProjection(). The outputs of the view a column of the model serves are those the column of the
    // same name of the nested model serves. A model no column of a projection reached serves every output, as does
    // each column of its nested model then.
    private void passKeptWholeOriginsToNested(IQueryModel model, IQueryModel nested) {
        final int index = keptWholeOrigins.keyIndex(model);
        if (index > -1) {
            return;
        }
        final ObjList<CharSequence> aliases = keptWholeOrigins.valueAt(index).keys();
        final LowerCaseCharSequenceObjHashMap<QueryColumn> nestedColumns = nested.getAliasToColumnMap();
        for (int i = 0, n = aliases.size(); i < n; i++) {
            final CharSequence alias = aliases.getQuick(i);
            if (nestedColumns.contains(alias)) {
                recordKeptWholeOrigins(nested, alias, recordedKeptWholeOrigins(model, alias));
            }
        }
    }

    // The first branch of a set operation the projection above it gives no column keeps every column of its SELECT,
    // see emitKeptWholeProjection(), and so does every other branch. A read that gives the first branch a column gives
    // every other branch the column at the same position, see propagateTopDownColumns0(), so the column of a branch
    // serves the outputs its counterpart in the first branch does.
    private void passKeptWholeOriginsToUnionBranches(IQueryModel nested) {
        if (keptWholeOrigins.keyIndex(nested) > -1) {
            // no projection gave the first branch outputs to serve, so every read needs each of its columns
            return;
        }
        final ObjList<QueryColumn> nestedColumns = nested.getBottomUpColumns();
        for (IQueryModel branch = nested.getUnionModel(); branch != null; branch = branch.getUnionModel()) {
            final ObjList<QueryColumn> branchColumns = branch.getBottomUpColumns();
            for (int i = 0, n = Math.min(nestedColumns.size(), branchColumns.size()); i < n; i++) {
                recordKeptWholeOrigins(branch, branchColumns.getQuick(i).getAlias(), recordedKeptWholeOrigins(nested, nestedColumns.getQuick(i).getAlias()));
            }
        }
    }

    /**
     * Sets {@link #hasNonEquiNullingJoin} for the current level. A RIGHT/FULL OUTER join whose ON
     * clause carries no plain cross-table equality gets no join context, so {@code homogenizeCrossJoins}
     * turns it into a CROSS_RIGHT/CROSS_FULL that {@code reorderTables} appends last, NULL-extending
     * every table joined before it. Runs before processJoinConditions, while the join types are still
     * RIGHT/FULL OUTER and no context has been built, so it predicts the homogenization by inspecting
     * the raw criteria instead of reading the (not-yet-built) context.
     */
    private void precomputeHasNonEquiNullingJoin(IQueryModel parent) throws SqlException {
        hasNonEquiNullingJoin = false;
        final ObjList<IQueryModel> joinModels = parent.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel joinModel = joinModels.getQuick(i);
            final int joinType = joinModel.getJoinType();
            if (joinType != IQueryModel.JOIN_RIGHT_OUTER && joinType != IQueryModel.JOIN_FULL_OUTER) {
                continue;
            }
            final ExpressionNode criteria = joinModel.getJoinCriteria();
            if (criteria != null && !criteriaHasCrossTableEquality(parent, criteria, i)) {
                hasNonEquiNullingJoin = true;
                return;
            }
        }
    }

    /**
     * Fills the per-level master-nulling-join anchors read by {@link #masterNullingJoinIndex} and
     * {@link #masterNullingJoinIndexInOrder}, so
     * each lookup is O(1) instead of an O(J) backward scan per predicate. One backward sweep per
     * array (locking in the first, hence outermost, match): nullingAnchorByModelPos by model
     * position, nullingAnchorByExecPos plus the nullingExecPosByModel inverse permutation by
     * execution-order position. The execution-order arrays are filled only when
     * the ordered join models are a full permutation; otherwise callers fall back conservatively.
     */
    private void precomputeNullingJoinAnchors(IQueryModel parent) {
        final ObjList<IQueryModel> joinModels = parent.getJoinModels();
        final int n = joinModels.size();
        nullingAnchorByModelPos.setAll(n, -1);
        int outermostNulling = -1;
        for (int i = n - 1; i >= 0; i--) {
            nullingAnchorByModelPos.setQuick(i, outermostNulling);
            if (outermostNulling < 0 && isMasterNullingJoinType(joinModels.getQuick(i).getJoinType())) {
                outermostNulling = i;
            }
        }

        final IntList ordered = parent.getOrderedJoinModels();
        isNullingExecOrderValid = ordered.size() == n;
        if (isNullingExecOrderValid) {
            nullingAnchorByExecPos.setAll(n, -1);
            nullingExecPosByModel.setAll(n, -1);
            int nearestNullingModel = -1;
            int outermostNullingModel = -1;
            for (int p = n - 1; p >= 0; p--) {
                nullingAnchorByExecPos.setQuick(p, nearestNullingModel);
                final int modelIndex = ordered.getQuick(p);
                nullingAnchorByModelPos.setQuick(modelIndex, outermostNullingModel);
                nullingExecPosByModel.setQuick(modelIndex, p);
                if (isMasterNullingJoinType(joinModels.getQuick(modelIndex).getJoinType())) {
                    nearestNullingModel = modelIndex;
                    if (outermostNullingModel < 0) {
                        outermostNullingModel = modelIndex;
                    }
                }
            }
        }
    }

    /**
     * Executes PIVOT IN subqueries and converts them to value lists.
     * <p>
     * Subqueries must be executed during the planning phase (not at runtime) because
     * PIVOT's IN values determine the output column metadata. Since RecordCursorFactory
     * requires fixed metadata at compile time, we cannot defer subquery execution to runtime.
     *
     * @return the number of FOR value combinations (Cartesian product of all FOR column values)
     */
    private int preparePivotForSelectSubquery(IQueryModel model, IQueryModel outerModel, SqlExecutionContext sqlExecutionContext) throws SqlException {
        ObjList<PivotForColumn> pivotForColumns = model.getPivotForColumns();
        CairoEngine engine = sqlExecutionContext.getCairoEngine();
        int forValueCombinations = 1;
        int maxPivotProducedColumns = engine.getConfiguration().getSqlPivotMaxProducedColumns();
        SqlCompiler compiler = null;
        try {
            // A function written in a view surfaces its execution requirements at the name of the outermost view in
            // the compiled SQL, see FunctionParser.enterExecutionRequirementPosition(). optimiseExpressionModels()
            // enters that name while it optimises a sub-query of a view; otherwise this PIVOT carries the name of
            // the view it is expanded from, if any.
            final ExpressionNode viewNameExpr = model.getViewNameExpr();
            final int enteredRequirementPosition = functionParser.getExecutionRequirementPosition();
            final int requirementPosition = enteredRequirementPosition > -1
                    ? enteredRequirementPosition
                    : viewNameExpr != null ? viewNameExpr.position : -1;

            for (int i = 0, n = pivotForColumns.size(); i < n; i++) {
                PivotForColumn pivotForColumn = pivotForColumns.getQuick(i);
                if (!pivotForColumn.isValueList()) {
                    ExpressionNode subQueryNode = pivotForColumn.getSelectSubqueryExpr();
                    assert subQueryNode != null;
                    final int valueLo = pivotForColumn.getValueList().size();
                    if (pivotInValueSource != null) {
                        // a compile of the same SELECT ran the sub-query, see setPivotInValueSource()
                        final int recordedIndex = pivotInValueSource.takePivotIn(subQueryNode.position);
                        pivotAliasMap.clear();
                        pivotAliasSequenceMap.clear();
                        for (int v = pivotInValueSource.getPivotInValueLo(recordedIndex), hi = pivotInValueSource.getPivotInValueHi(recordedIndex); v < hi; v++) {
                            final CharacterStoreEntry tokenCse = characterStore.newEntry();
                            tokenCse.put(pivotInValueSource.getPivotInValue(v));
                            addPivotInValue(pivotForColumn, tokenCse.toImmutable(), subQueryNode.position);
                        }
                    } else {
                        if (compiler == null) {
                            compiler = engine.getSqlCompiler();
                        }
                        runPivotInSubquery(
                                pivotForColumn,
                                subQueryNode,
                                compiler,
                                forValueCombinations,
                                maxPivotProducedColumns,
                                requirementPosition,
                                sqlExecutionContext
                        );
                    }
                    if (pivotInValueRecorder != null) {
                        pivotInValueRecorder.recordPivotIn(subQueryNode.position, pivotForColumn.getValueList(), valueLo, pivotForColumn.getValueList().size());
                    }
                    pivotForColumn.setSelectSubqueryExpr(null);
                    pivotForColumn.setIsValueList(true);
                }
                forValueCombinations *= pivotForColumn.getValueList().size();
                if (forValueCombinations > maxPivotProducedColumns) {
                    throw SqlException
                            .$(pivotForColumn.getInExpr().position, "PIVOT produces too many columns: ")
                            .put(forValueCombinations)
                            .put(", limit is ")
                            .put(maxPivotProducedColumns);
                }
            }

            int totalColumnCount = forValueCombinations * model.getPivotGroupByColumns().size();
            if (totalColumnCount > maxPivotProducedColumns) {
                throw SqlException
                        .$(model.getModelPosition(), "PIVOT produces too many columns: ")
                        .put(totalColumnCount)
                        .put(", limit is ")
                        .put(maxPivotProducedColumns);
            }
            return forValueCombinations;
        } finally {
            Misc.free(compiler);
        }
    }

    private void processEmittedJoinClauses(IQueryModel model) {
        // pick up join clauses emitted at initial analysis stage
        // as we merge contexts at this level no more clauses is to be emitted
        for (int i = 0, k = emittedJoinClauses.size(); i < k; i++) {
            addJoinContext(model, emittedJoinClauses.getQuick(i));
        }
    }

    /**
     * Splits "where" clauses into "and" concatenated list of boolean expressions.
     *
     * @param node expression n
     */
    private void processJoinConditions(
            IQueryModel parent,
            ExpressionNode node,
            boolean innerPredicate,
            IQueryModel joinModel,
            int joinIndex
    ) throws SqlException {
        ExpressionNode n = node;
        // pre-order traversal
        sqlNodeStack.clear();
        while (!sqlNodeStack.isEmpty() || n != null) {
            if (n != null) {
                // a tokenless node (e.g. a sub-query used directly as a boolean predicate)
                // is not a join op; route it to the default arm so it is kept as a plain
                // predicate and rejected later by filter compilation
                final int joinOp = n.token != null ? joinOps.get(n.token) : -1;
                final boolean isMovableInnerPredicate = joinOp != JOIN_OP_AND
                        && innerPredicate
                        && joinBarriers.excludes(joinModel.getJoinType());
                if (joinOp != JOIN_OP_AND && innerPredicate && joinIndex > 0
                        && joinModel.getJoinType() == IQueryModel.JOIN_HORIZON) {
                    tempIntHashSet.clear();
                    literalCollector.withModel(parent);
                    literalCollector.resetCounts();
                    traversalAlgo.traverse(n, literalCollector.to(tempIntHashSet));
                    if (tempIntHashSet.size() == 0 || (tempIntHashSet.size() == 1 && tempIntHashSet.get(0) == joinIndex)) {
                        addWhereNode(parent, joinIndex, n);
                        n = null;
                        continue;
                    }
                }
                switch (joinOp) {
                    case JOIN_OP_EQUAL:
                        analyseEquals(parent, n, innerPredicate, joinModel, joinIndex);
                        if (isMovableInnerPredicate) {
                            addModelOnPredicateFromCollectedIndexes(n, joinIndex);
                        }
                        n = null;
                        break;
                    case JOIN_OP_AND:
                        if (n.rhs != null) {
                            sqlNodeStack.push(n.rhs);
                        }
                        n = n.lhs;
                        break;
                    case JOIN_OP_REGEX:
                        final boolean isJoinBarrier = joinBarriers.contains(joinModel.getJoinType());
                        analyseRegex(parent, n, innerPredicate, joinIndex < 0 || !isJoinBarrier, joinIndex);
                        if (isMovableInnerPredicate) {
                            addModelOnPredicateFromCollectedIndexes(n, joinIndex);
                        }
                        if (isJoinBarrier) {
                            addOuterJoinExpression(parent, joinModel, joinIndex, n);
                        } else {
                            parent.addParsedWhereNode(n, innerPredicate);
                        }
                        n = null;
                        break;
                    default:
                        if (isMovableInnerPredicate) {
                            addModelOnPredicateIfSingleModel(parent, n, joinIndex);
                        }
                        if (joinBarriers.contains(joinModel.getJoinType())) {
                            addOuterJoinExpression(parent, joinModel, joinIndex, n);
                        } else {
                            parent.addParsedWhereNode(n, innerPredicate);
                        }
                        n = null;
                        break;
                }
            } else {
                n = sqlNodeStack.poll();
            }
        }
    }

    private void propagateHintsTo(IQueryModel targetModel, LowerCaseCharSequenceObjHashMap<CharSequence> hints) {
        if (targetModel == null || !targetModel.isOptimisable()) {
            return;
        }

        targetModel.copyHints(hints);
        var h = targetModel.getHints();

        IQueryModel nestedModel = targetModel.getNestedModel();
        if (nestedModel != null) {
            // A CTE is not within the lexical scope of its parent model. Don't propagate hints into it.
            // However, starting from the CTE model, do propagate its hints into its nested models.
            propagateHintsTo(nestedModel, nestedModel.isCteModel() ? nestedModel.getHints() : h);
        }

        // propagate hints to join models
        var joinModels = targetModel.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            propagateHintsTo(joinModels.getQuick(i), h);
        }
        // propagate to union model
        propagateHintsTo(targetModel.getUnionModel(), h);
    }

    private void propagateTopDownColumns(IQueryModel model, boolean allowColumnChange) {
        if (!model.isOptimisable()) {
            return;
        }
        propagateTopDownColumns0(model, true, null, allowColumnChange);
    }

    /**
     * Pushes columns from top to bottom models.
     * <p>
     * Adding or removing columns to/from union, except, intersect should not happen!
     * UNION/INTERSECT/EXCEPT-ed columns MUST be exactly as specified in the query, otherwise they might produce different result, e.g.
     * <pre>
     * SELECT a
     * FROM (
     *   SELECT 1 as a, 'b' as status
     *   UNION
     *   SELECT 1 as a, 'c' as status
     * );
     * </pre>
     * Now if we push a top-to-bottom and remove b from union column list then we'll get a single '1' but we should get two!
     * Same thing applies to INTERSECT & EXCEPT
     * The only thing that'd be safe to add SET models is a constant literal (but what's the point?).
     * Column/expression pushdown should (probably) ONLY happen for UNION with ALL!
     * <p>
     * allowColumnsChange - determines whether changing columns of given model is acceptable.
     * It is not for columns used in distinct, except, intersect, union (even transitively for the latter three!).
     */
    private void propagateTopDownColumns0(IQueryModel model, boolean topLevel, @Nullable IQueryModel papaModel, boolean allowColumnsChange) {
        final boolean distinctKeysOnly = distinctKeysOnlyForNested;
        distinctKeysOnlyForNested = false;
        if (!model.isOptimisable()) {
            return;
        }

        // copy columns to 'protect' column list that shouldn't be modified
        if (!allowColumnsChange && model.getBottomUpColumns().size() > 0) {
            model.copyBottomToTopColumns();
        }

        // skip over NONE model that does not have a table name
        final IQueryModel nested = skipNoneTypeModels(model.getNestedModel());
        model.setNestedModel(nested);
        final boolean nestedIsFlex = modelIsFlex(nested);
        final boolean nestedAllowsColumnChange = nested != null && nested.allowsColumnsChange()
                && model.allowsNestedColumnsChange();

        // By default, don't emit this model's columns to its UNION sibling by name. In UNION,
        // columns are matched by position, not name. A branch's column expressions reference its
        // own source names (e.g. "SELECT close price ..." references "close"), which generally
        // don't match the sibling's projection aliases (e.g. "price"), so only the
        // accidentally-equal names resolve. When the outer query selects nothing from the union
        // (e.g. count()/sum()), this used to prune just the immediate sibling down to those few
        // matching names while leaving the other branches intact, so the union sides diverged in
        // column count and code generation hit an assertion. The indexed propagation below (the
        // loop over unionColumnIndexes) handles cross-branch propagation correctly, by position.
        // The cairo.sql.legacy.union.column.propagation flag restores the old by-name emit.
        if (configuration.isCairoSqlLegacyUnionColumnPropagation()) {
            final IQueryModel union = skipNoneTypeModels(model.getUnionModel());
            if (!topLevel && modelIsFlex(union)) {
                emitColumnLiteralsTopDown(model.getColumns(), union);
            }
        }

        // process join models and their join conditions
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            final JoinContext jc = jm.getJoinContext();
            if (jc != null && jc.aIndexes.size() > 0) {
                // join clause
                for (int k = 0, z = jc.aIndexes.size(); k < z; k++) {
                    emitLiteralsTopDown(jc.aNodes.getQuick(k), model);
                    emitLiteralsTopDown(jc.bNodes.getQuick(k), model);

                    // Use vanilla column names (without table alias prefix) when
                    // emitting to the join model. The expression nodes carry the
                    // outer query's table aliases (e.g. "v2.max") which cannot be
                    // resolved within the join model's own scope (e.g. v2 internally
                    // uses aliases like "v1", "t0"). Using the plain column name
                    // allows the column to be found in the join model's alias map.
                    // alignJoinClauses() puts the join model's own column on the "a"
                    // side, so the "b" name belongs to another model: emitting it would
                    // add a same-named join model column that nothing references.
                    addTopDownColumn(jc.aNames.getQuick(k), jm);

                    if (papaModel != null) {
                        emitLiteralsTopDown(jc.aNodes.getQuick(k), papaModel);
                        emitLiteralsTopDown(jc.bNodes.getQuick(k), papaModel);
                    }
                }
            }

            // process post-join-where
            final ExpressionNode postJoinWhere = jm.getPostJoinWhereClause();
            if (postJoinWhere != null) {
                emitLiteralsTopDown(postJoinWhere, jm);
                emitLiteralsTopDown(postJoinWhere, model);
            }

            final ExpressionNode leftJoinWhere = jm.getOuterJoinExpressionClause();
            if (leftJoinWhere != null) {
                emitLiteralsTopDown(leftJoinWhere, jm);
                emitLiteralsTopDown(leftJoinWhere, model);
            }

            // UNNEST expressions reference columns from the base table (lateral binding).
            // Propagate these references so the base table includes them in its projection.
            if (jm.getJoinType() == JOIN_UNNEST) {
                final ObjList<ExpressionNode> unnestExprs = jm.getUnnestExpressions();
                for (int k = 0, z = unnestExprs.size(); k < z; k++) {
                    emitLiteralsTopDown(unnestExprs.getQuick(k), model);
                }
            }

            // process WINDOW JOIN dynamic bound expressions
            if (jm.getJoinType() == IQueryModel.JOIN_WINDOW) {
                final WindowJoinContext wjc = jm.getWindowJoinContext();
                if (wjc.isDynamicLo()) {
                    emitLiteralsTopDown(wjc.getLoExpr(), model);
                }
                if (wjc.isDynamicHi()) {
                    emitLiteralsTopDown(wjc.getHiExpr(), model);
                }
            }
        }

        final ExpressionNode postJoinWhere = model.getPostJoinWhereClause();
        if (postJoinWhere != null) {
            emitLiteralsTopDown(postJoinWhere, model);
        }

        // propagate join models columns in separate loop to catch columns added to models prior to the current one
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            final IQueryModel jm = joinModels.getQuick(i);
            propagateTopDownColumns0(jm, false, model, true);
        }

        // If this is a group by sub-query whose projection will be pruned to its top-down columns,
        // retain all non-selected grouping keys so pruning cannot collapse the keyed group by into a
        // scalar aggregate. This early pass preserves the key ordering for the common case where the
        // parent already contributed top-down columns; it is repeated once more below, after the
        // model's own WHERE/HAVING and ORDER BY literals have been emitted, to also cover a HAVING-style
        // filter that references only an aggregate alias (its literals are the sole top-down contributor,
        // so an empty list here would skip retention). For top level models the list is empty -> no-op.
        retainGroupByKeysAsTopDownColumns(model, distinctKeysOnly);

        // latest on
        if (model.getLatestBy().size() > 0) {
            emitLiteralsTopDown(model.getLatestBy(), model);
        }

        // Retain the base's designated timestamp when this model calls an aggregate that needs the base
        // ascending by it - twap(), sparkline(). sparkline()'s signature is sparkline(D): it reads the
        // designated timestamp from the frame rather than naming it, so nothing in the query text
        // references the timestamp column and top-down pruning drops it from the base's projection. The
        // base then reaches the code generator with no timestamp column at all, which is neither
        // orderable nor sortable, and the function has to refuse. twap(x, ts) names its timestamp and so
        // never had the problem, which is the whole difference between the two.
        if (nestedIsFlex
                && nestedAllowsColumnChange
                && hasAscendingTimestampGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), model.getColumns())) {
            final CharSequence timestamp = findTimestamp(nested);
            if (timestamp != null) {
                addTopDownColumn(timestamp, nested);
            }
        }

        if (model.getWhereClause() != null) {
            if (allowColumnsChange) {
                emitLiteralsTopDown(model.getWhereClause(), model);
            }
            if (nestedAllowsColumnChange) {
                // A model that projects applies its WHERE clause to the output of its projection, see
                // SqlCodeGenerator.generateQuery0Inner(), so a literal of the clause that names an output reads that
                // output, and the projection gives the nested model what the output reads, see
                // emitColumnLiteralsTopDown() below: b for a in SELECT b a, which a filter that stays above LATEST ON
                // names, a for b in SELECT a * 10 b, and a of t2 for a in SELECT t2.a a over a join of t1 and t2. A
                // column of the nested model named like the output, such as a of t1, is one the query does not read,
                // so the clause gives the nested model none of the outputs it names.
                final IQueryModel projection = model.getSelectModelType() != IQueryModel.SELECT_MODEL_NONE ? model : null;
                emitLiteralsTopDown(model.getWhereClause(), nested, projection);
                // Don't emit to nested union models by name here. In UNION, columns are matched
                // by position, not name. Name-based resolution can map to a wrong column index
                // in union branches. The indexed propagation below (emitColumnLiteralsTopDown loop)
                // correctly propagates columns by position.
            }
        }

        // propagate 'order by'
        if (!topLevel) {
            emitLiteralsTopDown(model.getOrderBy(), model);
        }

        // Repeat group by key retention now that the model's own WHERE/HAVING and ORDER BY literals
        // have been emitted into top-down columns. This covers HAVING-style filters on a group by
        // sub-query whose only top-down contribution is an aggregate alias (e.g. count() > 1); the
        // early pass above would have observed an empty list and skipped, letting pruning collapse the
        // keyed group by into a scalar aggregate. addTopDownColumn() dedupes by alias, so re-running is
        // idempotent and leaves the key ordering from the early pass untouched in the common case.
        retainGroupByKeysAsTopDownColumns(model, distinctKeysOnly);

        if (nestedIsFlex && nestedAllowsColumnChange) {
            if (isSubQueryKeptWhole) {
                emitKeptWholeProjection(model, nested);
            } else {
                emitColumnLiteralsTopDown(model.getColumns(), nested);
            }

            // Propagate the explicit timestamp declaration. This runs *after* the projection so
            // that a timestamp the projection already selects keeps its position in the select
            // list: top-down columns are appended in emit order, and the nested model is pruned
            // to them, so emitting the timestamp first would push it to the front and reorder
            // the user's projection (`SELECT x, ts FROM (t) TIMESTAMP(ts)` -> `ts, x`).
            // Don't emit to nested union models by name here. In UNION, columns are matched
            // by position, not name. Name-based resolution can map to a wrong column index
            // in union branches. The indexed propagation below (emitColumnLiteralsTopDown loop)
            // correctly propagates columns by position.
            if (model.getTimestamp() != null) {
                emitLiteralsTopDown(model.getTimestamp(), nested);
            }

            // The outputs a filter of this model keeps may read no column of the nested model, as a constant does, see
            // the WHERE clause above, and so may the outputs the parent asks for. Given no column, the nested model
            // would keep every column, and its scan would read every column. Its rows need one column. This runs
            // before the propagation to the branches of a set operation below, which gives them the column too.
            if (model.getWhereClause() != null && model.getSelectModelType() != IQueryModel.SELECT_MODEL_NONE) {
                addRowColumnIfNoTopDownColumns(nested);
            }

            // If any UNION branch is GROUP BY or an aggregating HORIZON JOIN, pre-add its
            // key column positions to nested's topDownColumns. Such branches need all key
            // columns for correct grouping, even if the outer query doesn't select them.
            // By adding them here (before the indexed propagation below), the
            // indexed loop will propagate them to ALL branches uniformly,
            // regardless of where the keyed branch sits in the UNION chain.
            if (nested.getUnionModel() != null && nested.getTopDownColumns().size() > 0) {
                final ObjList<QueryColumn> nestedBu = nested.getBottomUpColumns();
                IQueryModel groupByScan = nested;
                while (groupByScan != null) {
                    if (groupByScan.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY) {
                        final ObjList<QueryColumn> groupByBu = groupByScan.getBottomUpColumns();
                        for (int i = 0, n = groupByBu.size(); i < n; i++) {
                            QueryColumn qc = groupByBu.getQuick(i);
                            if (qc.getAst().type != FUNCTION || !functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token)) {
                                nested.addTopDownColumn(nestedBu.getQuick(i), nestedBu.getQuick(i).getAlias());
                                recordKeptWholeOrigins(nested, nestedBu.getQuick(i).getAlias(), null);
                            }
                        }
                    } else if (groupByScan.getSelectModelType() == IQueryModel.SELECT_MODEL_HORIZON_JOIN) {
                        // retainGroupByKeysAsTopDownColumns() keeps these columns in the horizon
                        // branch. A projection has no grouping columns, so it adds nothing here.
                        final ObjList<QueryColumn> groupingColumns = groupByScan.getHorizonJoinContext().getGroupingColumns();
                        for (int i = 0, n = groupingColumns.size(); i < n; i++) {
                            final int index = groupByScan.getColumnAliasIndex(groupingColumns.getQuick(i).getAlias());
                            if (index > -1 && index < nestedBu.size()) {
                                nested.addTopDownColumn(nestedBu.getQuick(index), nestedBu.getQuick(index).getAlias());
                                recordKeptWholeOrigins(nested, nestedBu.getQuick(index).getAlias(), null);
                            }
                        }
                    }
                    groupByScan = groupByScan.getUnionModel();
                }
            }

            final IntList unionColumnIndexes = tempIntList;
            unionColumnIndexes.clear();
            ObjList<QueryColumn> nestedTopDownColumns = nested.getTopDownColumns();
            for (int i = 0, n = nestedTopDownColumns.size(); i < n; i++) {
                unionColumnIndexes.add(nested.getColumnAliasIndex(nestedTopDownColumns.getQuick(i).getAlias()));
            }
            if (nested.getUnionModel() != null) {
                // a column of a branch can read another output of its SELECT, which every branch then keeps too
                addSameModelOutputPositions(nested, unionColumnIndexes);
            }

            IQueryModel unionModel = nested.getUnionModel();
            while (unionModel != null) {
                // promote bottom-up columns to top-down columns, which
                // indexes correspond to the chosen columns in the "nested" model
                ObjList<QueryColumn> cols = unionModel.getBottomUpColumns();
                for (int i = 0, n = unionColumnIndexes.size(); i < n; i++) {
                    QueryColumn qc = cols.getQuick(unionColumnIndexes.getQuick(i));
                    unionModel.addTopDownColumn(qc, qc.getAlias());
                    // the column of a branch serves the outputs its counterpart in the first branch does
                    recordKeptWholeOrigins(unionModel, qc.getAlias(), recordedKeptWholeOrigins(nested, nestedTopDownColumns.getQuick(i).getAlias()));
                }
                unionModel = unionModel.getUnionModel();
            }
            // The branches of the set operation of the view itself serve the outputs at their positions, see
            // keptWholeOutputOrigins().
            if (isSubQueryKeptWhole && nestedTopDownColumns.size() == 0 && !keptWholeOutputLayers.contains(nested)) {
                passKeptWholeOriginsToUnionBranches(nested);
            }
        }

        // go down the nested path
        if (nested != null) {
            distinctKeysOnlyForNested = configuration.isSqlDistinctGroupByKeyPruningEnabled()
                    && (isDistinctKeysConsumer(model) || (distinctKeysOnly && isDistinctPreservingPassThrough(model)));
            propagateTopDownColumns0(nested, false, null, nestedAllowsColumnChange);
            distinctKeysOnlyForNested = false;
        }

        final IQueryModel unionModel = model.getUnionModel();
        if (unionModel != null) {
            // we've to use this value because union-ed models don't have a back-reference and might not know they participate in set operation
            propagateTopDownColumns(unionModel, allowColumnsChange);
        }
    }

    /**
     * Propagates orderByAdvice to nested join models if certain conditions are met.
     * Advice should only be propagated if relevant.
     * Cases:
     * ASOF JOIN
     * Propagate if the ordering is for the primary table only, and timestamp-first
     * OTHER JOINs
     * Propagate down primary table only.
     *
     * @param model                  The current query model
     * @param jm                     The join model list for the current query model
     * @param orderByMnemonic        The advice 'strength'
     * @param orderByDirectionAdvice The advice direction
     */
    private void pushDownOrderByAdviceToJoinModels(IQueryModel model, ObjList<IQueryModel> jm, int orderByMnemonic, IntList orderByDirectionAdvice) {
        if (model == null) {
            return;
        }
        // loop over the join models
        // get primary model
        IQueryModel jm1 = jm.getQuiet(0);
        jm1 = jm1 != null ? jm1.getNestedModel() : null;
        if (jm1 == null) {
            return;
        }

        // get secondary model
        IQueryModel jm2 = jm1.getJoinModels().getQuiet(1);
        // don't propagate though group by, sample by, distinct or some window functions
        if (model.getGroupBy().size() != 0
                || model.getSampleBy() != null
                || model.getSelectModelType() == IQueryModel.SELECT_MODEL_DISTINCT
                || model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW_JOIN
                || model.windowStopPropagate()) {
            jm1.setAllowPropagationOfOrderByAdvice(false);
            if (jm2 != null) {
                jm2.setAllowPropagationOfOrderByAdvice(false);
            }
        }
        // time series joins require ascending timestamp order, external advice must not
        // influence them, especially passing INVARIANT mnemonic is dangerous,
        // because existing ordering might be omitted
        if (hasTimeSeriesJoin(jm1)) {
            optimiseOrderBy(jm1, OrderByMnemonic.ORDER_BY_UNKNOWN);
            return;
        }
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY) {
            if (jm1.getAllowPropagationOfOrderByAdvice()) {
                jm1.setOrderByAdviceMnemonic(orderByMnemonic);
                jm1.getOrderByAdvice().clear();
                jm1.getOrderByDirectionAdvice().clear();
            } else {
                orderByMnemonic = OrderByMnemonic.ORDER_BY_UNKNOWN;
            }
            optimiseOrderBy(jm1, orderByMnemonic);
            return;
        }
        // placeholder for prefix-stripped advice
        ObjList<ExpressionNode> advice;
        // Check if the orderByAdvice has names qualified by table names i.e 't1.ts' versus 'ts'
        final boolean orderByAdviceHasDot = checkForDot(orderByAdvice);
        // if order by advice has no table prefixes, we preserve original behaviour and pass it on.
        if (!orderByAdviceHasDot) {
            if (allAdviceIsForThisTable(jm1, orderByAdvice)) {
                orderByMnemonic = setAndCopyAdvice(jm1, orderByAdvice, orderByMnemonic, orderByDirectionAdvice);
            }
            optimiseOrderBy(jm1, orderByMnemonic);
            return;
        }
        // if the order by advice is for more than one table, don't propagate it, as a sort will be needed anyway
        if (!checkForConsistentPrefix(orderByAdvice)) {
            return;
        }
        // if the orderByAdvice prefixes do not match the primary table name, don't propagate it
        final CharSequence adviceToken = orderByAdvice.getQuick(0).token;
        final int dotLoc = Chars.indexOfLastUnquoted(adviceToken, '.');
        if (!(Chars.equalsNc(jm1.getTableName(), adviceToken, 0, dotLoc)
                || (jm1.getAlias() != null && Chars.equals(jm1.getAlias().token, adviceToken, 0, dotLoc)))) {
            optimiseOrderBy(jm1, orderByMnemonic);
            return;
        }
        // order by advice is pushable, so now we copy it and strip the table prefix
        advice = duplicateAdviceAndTakeSuffix();
        orderByMnemonic = setAndCopyAdvice(jm1, advice, orderByMnemonic, orderByDirectionAdvice);
        // recursive call
        optimiseOrderBy(jm1, orderByMnemonic);
    }

    /**
     * For a query like this: SELECT ts, b, c from x ORDER BY ts DESC, b DESC LIMIT 100
     * See the model:
     * `select-choose ts, b, c from (x timestamp (ts) order by ts desc, b desc) limit 100`
     * <p>
     * The limit is on the outer select-choose, and not the select-none.
     * This means that we fail to specialise the query whereas we would automatically
     * perform this push down in the case of negative limits.
     * <p>
     * After transformation, we get this model:
     * `select-choose ts, b, c from (x timestamp (ts) order by ts desc, b desc limit 100)`
     */
    private void pushLimitFromChooseToNone(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        IQueryModel nested = model.getNestedModel();
        Function loFunction;
        long limitValue;

        if (
                model.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE
                        && model.getLimitLo() != null
                        && model.getLimitHi() == null
                        && model.getUnionModel() == null
                        && model.getJoinModels().size() == 1
                        && model.getGroupBy().size() == 0
                        && model.getSampleBy() == null
                        && !model.isDistinct()
                        && hasNoAggregateQueryColumns(model)
                        && nested != null
                        && nested.isOptimisable()
                        && nested.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                        && nested.getOrderBy().size() > 1 // only for multi-sort case, to get limited size cursor
                        && nested.getWhereClause() == null
                        && nested.getTimestamp() != null
                        && Chars.equalsIgnoreCase(nested.getTimestamp().token, nested.getOrderBy().get(0).token)
                        && nested.getOrderByDirection().get(0) == IQueryModel.ORDER_DIRECTION_DESCENDING
                        && (loFunction = getLoFunction(model.getLimitLo(), executionContext)) != null
                        && (loFunction.isConstant() || loFunction.isRuntimeConstant())
                        && (limitValue = loFunction.getLong(null)) > 0
                        && (limitValue >= -executionContext.getCairoEngine().getConfiguration().getSqlMaxNegativeLimit())) {

            IQueryModel target;
            if (nested.hasSharedRefs()) {
                // nested is shared — create new model referencing same table
                target = queryModelPool.next();
                copyTableScan(nested, target);
                for (int i = 0, n = nested.getOrderBy().size(); i < n; i++) {
                    target.addOrderBy(nested.getOrderBy().get(i), nested.getOrderByDirection().get(i));
                }
                model.setNestedModel(target);
            } else {
                target = nested;
            }

            target.setLimit(model.getLimitLo(), null);
            model.setLimit(null, null);

            if (target.getOrderByAdvice().size() == 0) {
                for (int i = 0, n = target.getOrderBy().size(); i < n; i++) {
                    target.getOrderByAdvice().add(target.getOrderBy().get(i));
                    target.getOrderByDirectionAdvice().add(target.getOrderByDirection().get(i));
                }
                target.setAllowPropagationOfOrderByAdvice(false);
            }
        } else {
            pushLimitFromChooseToNone(model.getNestedModel(), executionContext);
        }
    }

    private ExpressionNode pushOperationOutsideAgg(ExpressionNode agg, ExpressionNode op, ExpressionNode column, ExpressionNode constant, IQueryModel model) {
        final QueryColumn qc = checkSimpleIntegerColumn(column, model);
        if (qc == null) {
            return agg;
        }

        agg.rhs = column;

        ExpressionNode count = expressionNodePool.next();
        count.token = "COUNT";
        count.type = FUNCTION;
        // INT and LONG are nullable, so we need to use COUNT(column) for them.
        if (qc.getColumnType() == ColumnType.INT || qc.getColumnType() == ColumnType.LONG) {
            count.paramCount = 1;
            count.rhs = column;
        } else {
            count.paramCount = 0;
        }
        count.position = agg.position;

        OperatorExpression mulOp = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("*");
        ExpressionNode mul = expressionNodePool.next().of(OPERATION, mulOp.operator.token, mulOp.precedence, agg.position);
        mul.paramCount = 2;
        mul.lhs = count;
        mul.rhs = constant;

        if (op.lhs == column) { // maintain order for subtraction
            op.lhs = agg;
            op.rhs = mul;
        } else {
            op.lhs = mul;
            op.rhs = agg;
        }

        return op;
    }

    private void pushPivotFiltersToInnerModel(IQueryModel model, IQueryModel innerModel) throws SqlException {
        final ObjList<PivotForColumn> pivotForColumns = model.getPivotForColumns();
        ExpressionNode pushedFilter = null;

        for (int i = 0, n = pivotForColumns.size(); i < n; i++) {
            PivotForColumn pivotForColumn = pivotForColumns.getQuick(i);
            ExpressionNode inExpr = pivotForColumn.getInExpr();
            CharacterStoreEntry entry = characterStore.newEntry();
            inExpr.toSink(entry);
            CharSequence alias = SqlUtil.createExprColumnAlias(
                    characterStore,
                    entry.toImmutable(),
                    pivotAliasMap,
                    pivotAliasSequenceMap,
                    configuration.getColumnAliasGeneratedMaxSize(),
                    true
            );
            pivotAliasMap.add(alias);
            pivotForColumn.setInExprAlias(alias);
            innerModel.addBottomUpColumn(queryColumnPool.next().of(alias, inExpr));
            ObjList<ExpressionNode> valueLists = pivotForColumn.getValueList();
            assert valueLists.size() != 0;

            ExpressionNode filter = expressionNodePool.next().of(FUNCTION, "IN", 0, inExpr.position);
            filter.paramCount = 1 + valueLists.size();
            if (filter.paramCount == 2) {
                filter.lhs = inExpr;
                filter.rhs = valueLists.getQuick(0);
            } else {
                filter.args.addReverseAll(valueLists);
                filter.args.add(inExpr);
            }
            if (pushedFilter != null) {
                ExpressionNode node = expressionNodePool.next().of(FUNCTION, "AND", 0, 0);
                node.paramCount = 2;
                node.lhs = pushedFilter;
                node.rhs = filter;
                pushedFilter = node;
            } else {
                pushedFilter = filter;
            }
        }

        if (pushedFilter != null) {
            ExpressionNode childWhereClause = model.getNestedModel().getWhereClause();
            if (childWhereClause == null) {
                model.getNestedModel().setWhereClause(pushedFilter);
            } else {
                ExpressionNode whereClause = expressionNodePool.next().of(FUNCTION, "AND", 0, 0);
                whereClause.paramCount = 2;
                whereClause.lhs = pushedFilter;
                whereClause.rhs = childWhereClause;
                model.getNestedModel().setWhereClause(whereClause);
            }
        }
    }

    // Pushes a designated-timestamp ORDER BY in the given direction into each subsequent union branch, so
    // the whole union scans uniformly. Validates all branches first (all-or-nothing): every branch must
    // have a designated timestamp and must not be shared - mutating a shared model would leak the injected
    // order into its other reference. The validation loop stashes each branch's timestamp so the apply
    // loop does not recompute the recursive findTimestamp walk.
    private boolean pushTimestampOrderIntoUnionBranches(IQueryModel firstSibling, int direction) {
        final ObjList<CharSequence> branchTimestamps = new ObjList<>();
        for (IQueryModel b = firstSibling; b != null; b = b.getUnionModel()) {
            final CharSequence ts = findTimestamp(b);
            if (ts == null || b.hasSharedRefs()) {
                return false;
            }
            branchTimestamps.add(ts);
        }
        int i = 0;
        for (IQueryModel b = firstSibling; b != null; b = b.getUnionModel()) {
            if (b.getOrderBy().size() == 0) {
                b.addOrderBy(nextLiteral(branchTimestamps.getQuick(i)), direction);
            }
            i++;
        }
        return true;
    }

    // The columns of the projection of a VIRTUAL model, see addSameModelReaderOrigins(), that read the nested model
    // and that the column at index reaches through the columns of the model it reads, itself included when it reads
    // the nested model. Collected once per column.
    private IntHashSet reachedNestedReaders(int index, IQueryModel model, IQueryModel nested, ObjList<QueryColumn> columns) {
        final IntHashSet known = keptWholeReachedReaders.getQuick(index);
        if (known != null) {
            // A column that the columns it reads read in turn is no column of a SELECT; the pending mark is empty.
            return known;
        }
        keptWholeReachedReaders.setQuick(index, REACHED_NESTED_READERS_PENDING);
        final IntHashSet reached = nextKeptWholeSet();
        if (addReachedNestedReaders(columns.getQuick(index).getAst(), model, nested, columns, reached)) {
            reached.add(index);
        }
        keptWholeReachedReaders.setQuick(index, reached);
        return reached;
    }

    /**
     * Rebuilds every {@code and_offset} wrapper that {@link #moveWhereInsideSubQueries} pushed into a
     * post-join filter into its {@code dateadd()} residual.
     * <p>
     * The pushdown wraps a predicate on a {@code dateadd()} column and moves the wrapper down one model
     * at a time, renaming the column at each hop. The optimiser tags the column by name only (see
     * {@link #detectTimestampOffset}), so the wrapper can stop above a table scan: when the column turns
     * into an aggregate or a SAMPLE BY bucket ({@code max(ts) ts}), or when a LIMIT, an outer join or a
     * union branch that can't take it blocks the path. Only a table scan's own filter goes through
     * interval extraction, which turns the wrapper into an interval, or rebuilds it when the column isn't
     * the designated timestamp ({@code ts2 AS ts}). Anywhere else the wrapper would reach the function
     * compiler, which has no {@code and_offset} function.
     * <p>
     * {@code SqlCodeGenerator#generateFilter0} rebuilds the wrappers left in any other model's WHERE
     * clause just before it compiles that filter. The join code compiles a post-join filter without
     * {@code generateFilter0}, so this pass rebuilds the wrappers there.
     * <p>
     * Each hop renamed the column literal for literal, so {@code dateadd(unit, stride, column)} where the
     * wrapper stopped is the original {@code dateadd()} column, and the rebuilt predicate filters the
     * rows the query asked for.
     */
    private void rebuildStrandedAndOffsets(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            final IQueryModel m = joinModels.getQuick(i);
            WhereClauseParser.rebuildStrandedAndOffsets(expressionNodePool, m.getPostJoinWhereClause(), null);
            rebuildStrandedAndOffsets(m.getNestedModel());
            rebuildStrandedAndOffsets(m.getUnionModel());
        }
    }

    // Records that the outputs of the view in origins, or every output when it is null, need the top-down
    // column alias of the model, while the columns of a query propagate in kept-whole mode. A column serves
    // the outputs of every projection column and clause that reaches it: a read that names only the other
    // outputs gives the column nothing, and every read needs one that a clause reaches.
    private void recordKeptWholeOrigins(IQueryModel model, CharSequence alias, @Nullable IntHashSet origins) {
        if (!isSubQueryKeptWhole) {
            return;
        }
        // a dry run withholds every column from the join models, see isWithheldFromProjection()
        assert !isKeptWholeDryRun;
        final int modelIndex = keptWholeOrigins.keyIndex(model);
        final LowerCaseCharSequenceObjHashMap<IntHashSet> columnOrigins;
        if (modelIndex > -1) {
            columnOrigins = notifyKeptWholePoolListener(keptWholeOriginMapPool.next());
            keptWholeOrigins.putAt(modelIndex, model, columnOrigins);
        } else {
            columnOrigins = keptWholeOrigins.valueAt(modelIndex);
        }
        final int index = columnOrigins.keyIndex(alias);
        if (index > -1) {
            // Shared rather than copied: a projection gives every column of a model it withholds the same outputs, and
            // a copy for each column would take time in proportion to the columns times the outputs.
            columnOrigins.putAt(index, alias, origins);
            return;
        }
        final IntHashSet recorded = columnOrigins.valueAtQuick(index);
        if (recorded == null) {
            return;
        }
        final boolean isOwned = recorded instanceof KeptWholeOrigins columnSet && columnSet.isOwned;
        if (origins == null || !takeKeptWholeWork(isOwned ? origins.size() : recorded.size() + origins.size())) {
            // past the limit of the work, the column serves every output, as one every read needs
            columnOrigins.putAt(index, alias, null);
        } else if (isOwned) {
            // the column made the set for itself, and no other column shares it yet
            recorded.addAll(origins);
        } else {
            // The set may serve other columns too: a projection shares the set of its column with the columns the
            // column reads. So the column takes a copy of its own.
            final KeptWholeOrigins union = notifyKeptWholePoolListener(keptWholeOriginsPool.next());
            union.isOwned = true;
            union.addAll(recorded);
            union.addAll(origins);
            columnOrigins.putAt(index, alias, union);
        }
    }

    // A non-equi outer join consumes the complete logical prefix as its master, so every prefix
    // model must execute before the boundary. tempIntHashSet marks a boundary whose prefix is
    // already recorded, so each boundary materializes its prefix only once.
    private void recordNullingJoinPrefix(IQueryModel parent, int boundaryIndex) {
        if (tempIntHashSet.add(boundaryIndex)) {
            for (int prefixIndex = 0; prefixIndex < boundaryIndex; prefixIndex++) {
                recordOrderingConstraint(parent, prefixIndex, boundaryIndex);
            }
        }
    }

    private void recordOrderingConstraint(IQueryModel parent, int parentIndex, int childIndex) {
        tempIntList.add(parentIndex);
        tempIntList.add(childIndex);
        addOrderingConstraint(parent, parentIndex, childIndex);
    }

    // Records the outputs of the view a column of a join model the projection withholds serves, see
    // isWithheldFromProjection(), without giving the model the column: a read that names one of those outputs gives
    // the model the column. The columns of the model the column reads serve them too, which they get as the
    // projection of the model is emitted to its nested model, see addSameModelReaderOrigins().
    private void recordWithheldColumn(IQueryModel joinModel, CharSequence columnName) {
        recordKeptWholeOrigins(joinModel, columnName, keptWholeEmittedOrigins);
    }

    // Records the outputs of the view that the columns of a join model of projectionJoinHolder serve, when a read that
    // names one of the outputs alone gives the join model no column of the projection, see emitKeptWholeProjection().
    // Such a read keeps the join model whole, so every column of it serves the outputs, and the columns the projection
    // gives it serve their own outputs too, see recordWithheldColumn(). A read that filters on an output gives the join
    // model what the projection column of the output reaches, as a read that names the output does: the projection
    // applies the filter to its own output, see propagateTopDownColumns0(). A join model that holds a sub-query, a CTE
    // or a view has no columns of its own, only the names of the columns of its nested model, see
    // passKeptWholeOriginsToNested().
    private void recordWithheldJoinOrigins(IQueryModel joinModel, IntHashSet outputs) {
        final ObjList<QueryColumn> joinColumns = joinModel.getBottomUpColumns();
        if (joinColumns.size() > 0) {
            for (int i = 0, n = joinColumns.size(); i < n; i++) {
                recordKeptWholeOrigins(joinModel, joinColumns.getQuick(i).getAlias(), outputs);
            }
        } else {
            final ObjList<CharSequence> joinColumnNames = joinModel.getAliasToColumnMap().keys();
            for (int i = 0, n = joinColumnNames.size(); i < n; i++) {
                recordKeptWholeOrigins(joinModel, joinColumnNames.getQuick(i), outputs);
            }
        }
    }

    // The outputs of the view the top-down column alias of the model serves, null for every output, see
    // recordKeptWholeOrigins(). A column no projection column or clause reached is one every read needs. Every column
    // of a model a projection withholds serves the outputs of the reads that keep the model whole, see
    // emitKeptWholeProjection().
    private @Nullable IntHashSet recordedKeptWholeOrigins(IQueryModel model, CharSequence alias) {
        if (!isSubQueryKeptWhole) {
            return null;
        }
        final LowerCaseCharSequenceObjHashMap<IntHashSet> columnOrigins = keptWholeOrigins.get(model);
        final IntHashSet origins = columnOrigins != null ? columnOrigins.get(alias) : null;
        if (origins instanceof KeptWholeOrigins columnSet) {
            // whoever takes the set shares it, so the column copies it before it adds to it, see recordKeptWholeOrigins()
            columnSet.isOwned = false;
        }
        return origins;
    }

    /**
     * Checks if the given expression references a specific column name.
     * Handles both simple names ("ts") and qualified names ("v.ts").
     */
    private boolean referencesColumn(ExpressionNode node, CharSequence columnName) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL && matchesColumnName(node.token, columnName)) {
            return true;
        }
        // Check children
        if (node.paramCount < 3) {
            return referencesColumn(node.lhs, columnName) || referencesColumn(node.rhs, columnName);
        } else {
            ObjList<ExpressionNode> args = node.args;
            for (int i = 0, n = args.size(); i < n; i++) {
                if (referencesColumn(args.getQuick(i), columnName)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Checks if the given predicate references ONLY the timestamp column/alias and constants.
     * This is used to determine if a predicate can safely be pushed down with timestamp offset.
     * Returns false if the predicate references any other columns (non-literal aliases).
     */
    private boolean referencesOnlyTimestampAlias(ExpressionNode node, IQueryModel model) {
        if (node == null) {
            return true;
        }

        // Get allowed timestamp tokens
        CharSequence timestampToken = model.getTimestamp() != null ? model.getTimestamp().token : null;
        CharSequence offsetAlias = model.getTimestampOffsetAlias();

        return referencesOnlyTimestampAliasRecursive(node, timestampToken, offsetAlias);
    }

    private boolean referencesOnlyTimestampAliasRecursive(ExpressionNode node, CharSequence timestampToken, CharSequence offsetAlias) {
        if (node == null) {
            return true;
        }

        // If this is a literal (column reference), check if it's the timestamp
        if (node.type == LITERAL) {
            // Check if it matches the timestamp token or offset alias
            return timestampToken != null && matchesColumnName(node.token, timestampToken) || offsetAlias != null && matchesColumnName(node.token, offsetAlias);
            // It's a column reference but not the timestamp - not allowed
        }

        // Constants are allowed
        if (node.type == CONSTANT) {
            return true;
        }

        // For functions/operations, check all children
        if (node.paramCount < 3) {
            return referencesOnlyTimestampAliasRecursive(node.lhs, timestampToken, offsetAlias)
                    && referencesOnlyTimestampAliasRecursive(node.rhs, timestampToken, offsetAlias);
        } else {
            ObjList<ExpressionNode> args = node.args;
            for (int i = 0, n = args.size(); i < n; i++) {
                if (!referencesOnlyTimestampAliasRecursive(args.getQuick(i), timestampToken, offsetAlias)) {
                    return false;
                }
            }
            return true;
        }
    }

    private void registerTransitiveFilterFact(
            CharSequence name,
            int modelIndex,
            ExpressionNode constNode,
            int modelOnJoinIndex,
            CharSequence token
    ) {
        tmpStringSink.clear();
        tmpStringSink.put(modelIndex).put(':').put(name);
        final int currentProvenance = constNameToIndex.get(tmpStringSink);
        if (currentProvenance == 0 && modelOnJoinIndex >= 0) {
            return;
        }
        // The map stores zero for model-output predicates and the positive join index for INNER ON predicates.
        final boolean isNew = constNameToIndex.put(tmpStringSink, modelOnJoinIndex >= 0 ? modelOnJoinIndex : 0);
        final CharSequence key = isNew ? constNameToIndex.keys().getLast() : tmpStringSink;
        constNameToNode.put(key, constNode);
        constNameToToken.put(key, token);
    }

    /**
     * Registers a window function in the hash map for future deduplication lookups.
     *
     * @param column The window column to register
     * @param hash   Pre-computed hash from ExpressionNode.deepHashCode(column.getAst())
     */
    private void registerWindowFunction(QueryColumn column, int hash) {
        ObjList<QueryColumn> list = getOrCreateColumnListForHash(hash);
        list.add(column);
    }

    // SAMPLE BY FILL cannot tell apart the rows of two grouping sets that hold the same keys, so it
    // rejects them. Two keys are the same when they name one column. SqlParser drops repeated key
    // tokens and rejects "t.a" next to "a", so two keys name one column only through a SELECT alias,
    // as in "a x ... GROUPING SETS ((a), (x))" or "t.a x ... GROUPING SETS ((a), (x))". This method
    // gives each key a class id, shared by the keys that name one column, and compares the sets by
    // their sorted, distinct class ids in a hash set. A 12-key CUBE thus checks 4,096 short strings
    // rather than 8 million pairs of sets.
    private void rejectDuplicateGroupingSets(IQueryModel selectModel, IQueryModel model, int fillPosition) throws SqlException {
        final ObjList<ExpressionNode> groupBy = model.getGroupBy();
        final int keyCount = groupBy.size();
        groupingSetKeyClassMap.clear();
        // A bare column name is the same key as every qualified form of it, so its class comes first.
        for (int i = 0; i < keyCount; i++) {
            final CharSequence column = resolveGroupingSetKeyColumn(selectModel, groupBy.getQuick(i).token);
            if (column != null && Chars.indexOfLastUnquoted(column, '.') < 0) {
                groupingSetKeyClassMap.putIfAbsent(column, groupingSetKeyClassMap.size());
            }
        }
        groupingSetBareKeyQualifiedForms.clear();
        groupingSetKeyClasses.clear();
        for (int i = 0; i < keyCount; i++) {
            final CharSequence column = resolveGroupingSetKeyColumn(selectModel, groupBy.getQuick(i).token);
            if (column == null) {
                // The alias of an expression is a key of its own. Class ids from the map stay
                // below keyCount, so this one is distinct from all of them.
                groupingSetKeyClasses.add(keyCount + i);
                continue;
            }
            final int dotPos = Chars.indexOfLastUnquoted(column, '.');
            if (dotPos >= 0) {
                final int bareIndex = groupingSetKeyClassMap.keyIndex(column, dotPos + 1, column.length());
                if (bareIndex < 0) {
                    final int classId = groupingSetKeyClassMap.valueAt(bareIndex);
                    final CharSequence qualifiedForm = groupingSetBareKeyQualifiedForms.getQuiet(classId);
                    if (qualifiedForm == null) {
                        groupingSetBareKeyQualifiedForms.extendAndSet(classId, column);
                    } else if (!Chars.equalsIgnoreCase(qualifiedForm, column)) {
                        // A table has one name in a query, so "p.a" and "q.a" name two tables. Then
                        // "a" is ambiguous, or one of the qualified names is invalid, and the query
                        // fails when the optimiser resolves its columns. Leave the error to that.
                        return;
                    }
                    groupingSetKeyClasses.add(classId);
                    continue;
                }
                groupingSetKeyClassMap.putIfAbsent(column, groupingSetKeyClassMap.size());
            }
            groupingSetKeyClasses.add(groupingSetKeyClassMap.get(column));
        }

        final ObjList<IntList> groupingSets = model.getGroupingSets();
        groupingSetCanonicalForms.clear();
        for (int i = 0, n = groupingSets.size(); i < n; i++) {
            final IntList set = groupingSets.getQuick(i);
            groupingSetClassIds.clear();
            for (int k = 0, m = set.size(); k < m; k++) {
                groupingSetClassIds.add(groupingSetKeyClasses.getQuick(set.getQuick(k)));
            }
            groupingSetClassIds.sortGroups(1);
            groupingSetSink.clear();
            for (int k = 0, m = groupingSetClassIds.size(); k < m; k++) {
                final int classId = groupingSetClassIds.getQuick(k);
                // A key listed twice in a set, as in "(a, a)", leaves the set unchanged.
                if (k == 0 || classId != groupingSetClassIds.getQuick(k - 1)) {
                    groupingSetSink.put(classId).put(',');
                }
            }
            if (!groupingSetCanonicalForms.add(groupingSetSink)) {
                throw SqlException.$(fillPosition, "SAMPLE BY FILL is not supported with duplicate grouping sets");
            }
        }
    }

    // The propagation in kept-whole mode fills containers, and sets it takes from pools of its own, which grow with the
    // projections it walks, up to KEPT_WHOLE_WORK_LIMIT entries. Kept, they would hold that capacity for the life of
    // the compiler, and a later statement that cleared them would pay for it. The containers and the pools start over
    // instead, as the next statements of the compiler rarely propagate in kept-whole mode. endKeptWholePropagation(),
    // which calls this, drops every other reference the optimiser holds to their objects, so the objects go with them.
    private void releaseKeptWholeMemory() {
        keptWholeColumnIndexes = new LowerCaseCharSequenceIntHashMap();
        keptWholeColumnJoins = new ObjList<>();
        keptWholeColumnOrigins = new ObjList<>();
        keptWholeNeededOrigins = new ObjHashSet<>();
        keptWholeOrigins = new ObjObjHashMap<>();
        keptWholeOutputLayers = new ObjHashSet<>();
        keptWholeReachedReaders = new ObjList<>();
        keptWholeReaderOrigins = new ObjList<>();
        keptWholeServedOrigins = new ObjHashSet<>();
        keptWholeWithheldJoins = new IntHashSet();
        keptWholeOriginMapPool.resetCapacity();
        keptWholeOriginsPool.resetCapacity();
        keptWholeSetPool.resetCapacity();
    }

    /**
     * Identify joined tables without join clause and try to find other reversible join clauses
     * that may be applied to it. For example when these tables joined
     * <p>
     * from a
     * join b on c.x = b.x
     * join c on c.y = a.y
     * <p>
     * the system that prefers child table with the lowest index will attribute c.x = b.x clause to
     * table "c" leaving "b" without clauses.
     */
    @SuppressWarnings({"StatementWithEmptyBody"})
    private void reorderTables(IQueryModel model) {
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        int n = joinModels.size();

        tempCrosses.clear();
        // collect crosses
        for (int i = 0; i < n; i++) {
            IQueryModel q = joinModels.getQuick(i);
            if (q.getJoinContext() == null || q.getJoinContext().parents.size() == 0) {
                tempCrosses.add(i);
            }
        }

        int cost = Integer.MAX_VALUE;
        int root = -1;

        // analyse state of tree for each set of n-1 crosses
        for (int z = 0, zc = tempCrosses.size(); z < zc; z++) {
            for (int i = 0; i < zc; i++) {
                if (z != i) {
                    int to = tempCrosses.getQuick(i);
                    final JoinContext jc = joinModels.getQuick(to).getJoinContext();
                    // look above i up to OUTER join
                    for (int k = i - 1; k > -1 && swapJoinOrder(model, to, k, jc); k--) ;
                    // look below i for up to OUTER join
                    for (int k = i + 1; k < n && swapJoinOrder(model, to, k, jc); k++) ;
                }
            }

            applyModelOnOrderingConstraints(model);
            IntList ordered = model.nextOrderedJoinModels();
            int thisCost = doReorderTables(model, ordered);

            // we have to have root, even if it is expensive
            // so the first iteration sets the root regardless
            // the following iterations might improve it
            if (thisCost < cost || root == -1) {
                root = z;
                cost = thisCost;
                model.setOrderedJoinModels(ordered);
            }
        }

        assert root != -1;
    }

    private ExpressionNode replaceColumnWithAlias(ExpressionNode node, IQueryModel model) throws SqlException {
        if (node != null && node.type == LITERAL) {
            final CharSequence col = node.token;
            final int dot = Chars.indexOfLastUnquoted(col, '.');
            final CharSequence alias = validateColumnAndGetAlias(model, col, dot, node.position);
            if (alias != null) {
                return expressionNodePool.next().of(LITERAL, alias, node.precedence, node.position);
            }
        }
        return node;
    }

    private void replaceColumnsWithAliases(ExpressionNode node, IQueryModel model) throws SqlException {
        sqlNodeStack.clear();

        ExpressionNode temp = replaceColumnWithAlias(node, model);
        if (temp != node) {
            node.of(LITERAL, temp.token, node.precedence, node.position);
            return;
        }

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        temp = replaceColumnWithAlias(node.rhs, model);
                        if (node.rhs == temp) {
                            sqlNodeStack.push(node.rhs);
                        } else {
                            node.rhs = temp;
                        }
                    }

                    if (node.lhs != null) {
                        temp = replaceColumnWithAlias(node.lhs, model);
                        if (temp == node.lhs) {
                            node = node.lhs;
                        } else {
                            node.lhs = temp;
                            node = null;
                        }
                    } else {
                        node = null;
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        temp = replaceColumnWithAlias(e, model);
                        if (e == temp) {
                            sqlNodeStack.push(e);
                        } else {
                            node.args.setQuick(i, temp);
                        }
                    }

                    ExpressionNode e = node.args.getQuick(0);
                    temp = replaceColumnWithAlias(e, model);
                    if (e == temp) {
                        node = e;
                    } else {
                        node.args.setQuick(0, temp);
                        node = null;
                    }
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }
    }

    private ExpressionNode replaceIfAggregateOrLiteral(
            @Transient ExpressionNode node,
            IQueryModel groupByModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases
    ) throws SqlException {
        if (node != null &&
                ((node.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(node.token)) || node.type == LITERAL)) {
            CharSequence alias = findColumnByAst(groupByNodes, groupByAliases, node);
            if (alias == null) {
                // check if it's an already selected column, so that we don't need to add it as a key
                if (node.type == LITERAL) {
                    final CharSequence translatingAlias = translatingModel.getColumnNameToAliasMap().get(node.token);
                    if (translatingAlias != null) {
                        // For window joins, the caller passes windowJoinModel as both translatingModel and
                        // groupByModel (see emitAggregatesAndLiterals call in rewriteSelect0HandleOperation).
                        // In this case, the column was already added to windowJoinModel, so we can use
                        // the translating alias directly. The groupByNodes/groupByAliases lists are not
                        // used for window joins since GROUP BY is disallowed with WINDOW JOIN.
                        if (translatingModel == groupByModel) {
                            return nextLiteral(translatingAlias);
                        }
                        final CharSequence existingAlias = groupByModel.getColumnNameToAliasMap().get(translatingAlias);
                        if (existingAlias != null) {
                            // great! there is a matching key, so let's refer its alias and call it a day
                            final ExpressionNode replaceNode = !Chars.equalsIgnoreCase(existingAlias, node.token)
                                    ? nextLiteral(existingAlias)
                                    : node;
                            // don't forget to add the column to group by lists, if it's not there already
                            if (findColumnByAst(groupByNodes, groupByAliases, replaceNode) == null) {
                                groupByNodes.add(replaceNode);
                                groupByAliases.add(existingAlias);
                            }
                            return replaceNode;
                        }
                    }
                }

                // it's an aggregate function, or a non-selected column, so let's add it to the group by model and lists

                alias = createColumnAlias(node, groupByModel);
                groupByAliases.add(alias);

                if (node.type == LITERAL) {
                    // it's a non-selected column, first of all, add it to the inner models
                    doReplaceLiteral(node, translatingModel, innerVirtualModel, baseModel, true, false, false);
                    // the column is now present in the inner models under the alias, thus we have to refer to it via the alias
                    node = nextLiteral(alias);
                    groupByNodes.add(node);
                    groupByModel.addBottomUpColumn(queryColumnPool.next().of(alias, node));
                    return node;
                }

                groupByNodes.add(deepClone(expressionNodePool, node));
                groupByModel.addBottomUpColumn(queryColumnPool.next().of(alias, node));
            }

            return nextLiteral(alias);
        }
        return node;
    }

    private ExpressionNode replaceIfCursor(
            @Transient ExpressionNode node,
            IQueryModel cursorModel,
            @Nullable IQueryModel innerVirtualModel,
            IQueryModel translatingModel,
            IQueryModel baseModel,
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (node != null && functionParser.getFunctionFactoryCache().isCursor(node.token)) {
            return nextLiteral(
                    addCursorFunctionAsCrossJoin(
                            node,
                            null,
                            cursorModel,
                            innerVirtualModel,
                            translatingModel,
                            baseModel,
                            sqlExecutionContext,
                            sqlParserCallback
                    ).getAlias()
            );
        }
        return node;
    }

    private ExpressionNode replaceIfGroupByExpressionOrAggregate(
            ExpressionNode node,
            IQueryModel groupByModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases
    ) throws SqlException {
        CharSequence alias = findColumnByAst(groupByNodes, groupByAliases, node);
        if (alias != null) {
            return nextLiteral(alias);
        } else if (node.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(node.token)) {
            QueryColumn qc = queryColumnPool.next().of(createColumnAlias(node, groupByModel), node);
            groupByModel.addBottomUpColumn(qc);
            return nextLiteral(qc.getAlias());
        }

        if (node.type == LITERAL) {
            throw SqlException.$(node.position, "column must appear in GROUP BY clause or aggregate function");
        }

        return node;
    }

    private ExpressionNode replaceIfWindowFunction(
            @Transient ExpressionNode node,
            IQueryModel windowModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        if (node != null && node.windowExpression != null) {
            // Extract any nested window functions from arguments to inner window model.
            // This modifies the AST in-place, replacing nested windows with literal references.
            extractAndRegisterNestedWindowFunctions(node, translatingModel, innerVirtualModel, baseModel, 0);

            // Validate that PARTITION BY and ORDER BY don't contain window functions
            validateNoWindowFunctionsInWindowSpec(node.windowExpression);

            // Check if an identical window function already exists in the model
            // (must be done AFTER extraction so we compare the modified AST)
            ObjList<QueryColumn> existingColumns = windowModel.getBottomUpColumns();
            for (int i = 0, n = existingColumns.size(); i < n; i++) {
                QueryColumn existing = existingColumns.getQuick(i);
                if (ExpressionNode.compareNodesExact(node, existing.getAst())) {
                    // Found duplicate - reuse the existing alias
                    return nextLiteral(existing.getAlias());
                }
            }

            WindowExpression wc = node.windowExpression;
            // Create alias for the window column if not already set
            CharSequence alias = wc.getAlias();
            if (alias == null) {
                alias = createColumnAlias(node, windowModel);
                wc.of(alias, node);
            }
            windowModel.addBottomUpColumn(wc);
            // Register in hash map for future deduplication lookups
            // (ensures findDuplicateWindowFunction can find this window when processing later columns)
            int hash = ExpressionNode.deepHashCode(node);
            registerWindowFunction(wc, hash);
            // Emit literals referenced by the window column to inner models
            emitLiterals(node, translatingModel, innerVirtualModel, baseModel, true, true, false);
            // Emit partition-by and order-by columns of the window spec
            replaceLiteralList(innerVirtualModel, translatingModel, baseModel, wc.getPartitionBy());
            replaceLiteralList(innerVirtualModel, translatingModel, baseModel, wc.getOrderBy());
            return nextLiteral(alias);
        }
        return node;
    }

    private ExpressionNode replaceLiteral(
            @Transient ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            boolean addColumnToInnerVirtualModel,
            boolean windowCall,
            boolean preserveQualifiedNames
    ) throws SqlException {
        if (node != null && node.type == LITERAL) {
            try {
                return doReplaceLiteral(
                        node,
                        translatingModel,
                        innerVirtualModel,
                        baseModel,
                        addColumnToInnerVirtualModel,
                        windowCall,
                        preserveQualifiedNames
                );
            } catch (SqlException e) {
                if (functionParser.findNoArgFunction(node)) {
                    node.type = FUNCTION;
                } else {
                    throw e;
                }
            }
        }
        return node;
    }

    private void replaceLiteralList(
            IQueryModel innerVirtualModel,
            IQueryModel translatingModel,
            IQueryModel baseModel,
            ObjList<ExpressionNode> list
    ) throws SqlException {
        for (int j = 0, n = list.size(); j < n; j++) {
            final ExpressionNode node = list.getQuick(j);
            emitLiterals(node, translatingModel, innerVirtualModel, baseModel, true, true, false);
            list.setQuick(j, replaceLiteral(node, translatingModel, innerVirtualModel, baseModel, true, true, false));
        }
    }

    /**
     * Try to replace the node as a window function first; if it isn't one,
     * try to emit it as a column literal so that non-window column references
     * (e.g. in THEN/ELSE branches of a CASE) are propagated through the model chain.
     */
    private ExpressionNode replaceWindowFunctionOrLiteral(
            @Transient ExpressionNode node,
            IQueryModel windowModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        ExpressionNode n = replaceIfWindowFunction(node, windowModel, translatingModel, innerVirtualModel, baseModel);
        if (n != node) {
            return n;
        }
        n = replaceLiteral(node, translatingModel, innerVirtualModel, baseModel, true, false, false);
        if (n != node) {
            // The node was a column literal. replaceLiteral added it to
            // translatingModel and innerVirtualModel, but windowModel also
            // needs a passthrough so the outer virtual model can see it.
            CharSequence alias = n.token;
            if (windowModel.getAliasToColumnMap().excludes(alias)) {
                windowModel.addBottomUpColumnIfNotExists(nextColumn(alias));
            }
        }
        return n;
    }

    /**
     * Writes onto the model directly below an order-sensitive consumer the
     * {@code ORDER BY <designated timestamp>} the upgrade notes already tell users to write, when that
     * consumer sits over a UNION ALL. The consumers are a SAMPLE BY and an aggregate that declares
     * {@link FunctionFactory#requiresAscendingDesignatedTimestamp()} - twap(), sparkline().
     * <p>
     * A SAMPLE BY that walks buckets forward in a single pass - FILL other than NONE, ALIGN TO FIRST
     * OBSERVATION, FROM ... TO - needs its base in ascending designated-timestamp order, and a UNION ALL
     * concatenates rather than merges, so it does not provide one. The ordered plan for that base already
     * exists: an ORDER BY on the union's timestamp routes to MergeUnionAllRecordCursorFactory, which k-way
     * merges the branches and reports FORWARD honestly. The SAMPLE BY simply had no way to ask for it -
     * order-by advice is deliberately not propagated through an aggregating model
     * (see pushDownOrderByAdviceToJoinModels), because an outer ORDER BY on a SAMPLE BY result says nothing
     * about the base's order. Restating the requirement as an actual ORDER BY on the base does ask for it,
     * and every existing mechanism then fires, including the merge.
     * <p>
     * It is free when the base is already ascending: generateOrderBy elides an ORDER BY whose single column
     * is the designated timestamp in the direction the base already scans.
     * <p>
     * The walk is load-bearing. An ORDER BY or a LIMIT that the user wrote between the SAMPLE BY and the
     * UNION ALL makes the row order - or the row set - theirs, not ours to restate: an
     * {@code ORDER BY <non-timestamp column>} there legitimately drops the designated timestamp, and
     * restating a timestamp order across it resurrects a query that must keep refusing with "base query does
     * not provide designated TIMESTAMP column" (SampleByTest#testTimestampIsRequiredBeforeSubqueryWithExplicitTs2).
     * A model with shared references is skipped for the same reason: its rows are consumed by more than one
     * parent, only one of which asked for this order.
     * <p>
     * An ORDER BY on the consumer itself is the same question asked one level up, and the answer is the same
     * except in one case: {@code ORDER BY <designated timestamp>} ascending asks for the order this method
     * restates, so bailing on it buys nothing and costs the merge. That one spelling is admitted - see
     * {@link #isAscendingTimestampOrderBy(IQueryModel, CharSequence)} for what "that one spelling" excludes.
     * Order-by advice reaching this model is the same question asked through a channel that does not record
     * which spelling produced it, so the one spelling that asks for exactly this order is admitted and every
     * other advice bails - that spelling is what
     * {@code select * from (<sample by over a union>) order by ts} produces.
     */
    private void restateTimestampOrderForOrderSensitiveBase(IQueryModel model) {
        if (!hasNestedUnionAll(model)) {
            return;
        }
        if (model.getSampleBy() == null
                && !hasAscendingTimestampGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), model.getColumns())) {
            return;
        }
        if (model.getOrderBy().size() > 0 || model.getOrderByAdvice().size() > 0) {
            // An ORDER BY the consumer wrote, or one its parent asked for through the advice channel, is
            // only admitted when it asks for the order this method restates - which it can only do
            // through a timestamp the consumer projects.
            final CharSequence consumerTimestamp = findTimestamp(model);
            if (consumerTimestamp == null) {
                return;
            }
            if (model.getOrderBy().size() > 0 && !isAscendingTimestampOrderBy(model, consumerTimestamp)) {
                return;
            }
            if (model.getOrderByAdvice().size() > 0 && !isAscendingTimestampOrderByAdvice(model, consumerTimestamp)) {
                return;
            }
        }
        final IQueryModel base = model.getNestedModel();
        if (base == null) {
            return;
        }
        // Find the model to write the ORDER BY onto. It is the one directly above the union head, and
        // only that one: an ORDER BY there reaches the union branches through the advice channel and
        // selects MergeUnionAllRecordCursorFactory, while the same ORDER BY written one projection
        // higher sorts instead - on this branch and on master alike, so this is a property of the
        // planner rather than of the restatement. Injecting at the immediate base therefore repaired
        // only the spelling where the two coincide, which is the UNION ALL as the consumer's immediate
        // nested model. Every model passed through on the way down has to hand its base's rows on in
        // the order it received them, or the restated order is not the order the consumer sees.
        IQueryModel target = null;
        boolean hasUnion = false;
        for (IQueryModel m = base; m != null; m = m.getNestedModel()) {
            if (m.getOrderBy().size() > 0 || m.getLimitLo() != null || m.hasSharedRefs()) {
                return;
            }
            if (m.getUnionModel() != null && m.getSetOperationType() == IQueryModel.SET_OPERATION_UNION_ALL) {
                hasUnion = true;
                break;
            }
            if (!isRowOrderPreserving(m)) {
                return;
            }
            target = m;
        }
        if (!hasUnion) {
            return;
        }
        if (target == null) {
            // base is the union head itself, so there is no model between it and the consumer to carry
            // the ORDER BY. Keep writing it onto base, as before.
            target = base;
        }
        // Resolve the timestamp against the target, not against the consumer: the ORDER BY has to name a
        // column the model it lands on projects. Resolving it against the consumer made this method
        // inert for the whole flagged-aggregate arm, because a group by calling twap(x, ts) or
        // sparkline(x) projects the aggregate and not the timestamp, so the consumer's
        // columnNameToAliasMap has no entry for it and every such query fell through to the sort.
        final CharSequence timestamp = findTimestamp(target);
        if (timestamp == null) {
            return;
        }
        target.addOrderBy(nextLiteral(timestamp), IQueryModel.ORDER_DIRECTION_ASCENDING);
    }

    private void resolveJoinColumns(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        final int size = joinModels.size();
        final CharSequence modelAlias = setAndGetModelAlias(model);
        // collect own alias
        collectModelAlias(model, 0, model);
        if (size > 1) {
            for (int i = 1; i < size; i++) {
                final IQueryModel jm = joinModels.getQuick(i);
                final ObjList<ExpressionNode> jc = jm.getJoinColumns();
                final int joinColumnsSize = jc.size();

                if (joinColumnsSize > 0) {
                    final CharSequence jmAlias = setAndGetModelAlias(jm);
                    ExpressionNode joinCriteria = jm.getJoinCriteria();
                    for (int j = 0; j < joinColumnsSize; j++) {
                        ExpressionNode node = jc.getQuick(j);
                        ExpressionNode eq = makeOperation("=", makeModelAlias(modelAlias, node), makeModelAlias(jmAlias, node));
                        if (joinCriteria == null) {
                            joinCriteria = eq;
                        } else {
                            joinCriteria = makeOperation("and", joinCriteria, eq);
                        }
                    }
                    jm.setJoinCriteria(joinCriteria);
                }
                resolveJoinColumns(jm);
                collectModelAlias(model, i, jm);
            }
        }

        if (model.getNestedModel() != null) {
            resolveJoinColumns(model.getNestedModel());
        }

        // and union models too
        if (model.getUnionModel() != null) {
            resolveJoinColumns(model.getUnionModel());
        }
    }

    private void resolveLateralCountTemplateByProvenance(
            QueryColumn template,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        final CharSequence markerAlias = template.getAlias();
        final ObjList<IQueryModel> joinModels = baseModel.getJoinModels();
        int modelIndex = -1;
        QueryColumn markerColumn = null;
        for (int j = 0, jn = joinModels.size(); j < jn; j++) {
            markerColumn = joinModels.getQuick(j).getAliasToColumnMap().get(markerAlias);
            if (markerColumn != null && markerColumn.isGenerated()) {
                modelIndex = j;
                break;
            }
        }
        if (modelIndex == -1
                || !isLateralCountTemplateResolvable(template.getAst(), translatingModel, innerVirtualModel, baseModel, markerAlias)) {
            return;
        }
        final IQueryModel joinModel = joinModels.getQuick(modelIndex);
        final QueryColumn markerTerminal = chaseLateralOrigin(joinModel, markerColumn);
        final ObjList<QueryColumn> translatingColumns = translatingModel.getBottomUpColumns();
        for (int k = 0, kn = translatingColumns.size(); k < kn; k++) {
            QueryColumn translatingColumn = translatingColumns.getQuick(k);
            ExpressionNode ast = translatingColumn.getAst();
            if (ast == null
                    || ast.type != LITERAL
                    || lateralCountTemplateMap.get(translatingColumn.getAlias()) != null) {
                continue;
            }
            int dot = Chars.indexOfLastUnquoted(ast.token, '.');
            QueryColumn start;
            if (dot > -1) {
                if (baseModel.getModelAliasIndex(ast.token, 0, dot) != modelIndex) {
                    continue;
                }
                start = joinModel.getAliasToColumnMap().get(ast.token, dot + 1, ast.token.length());
            } else {
                start = joinModel.getAliasToColumnMap().get(ast.token);
            }
            if (start == null || start == markerColumn) {
                continue;
            }
            if (chaseLateralOrigin(joinModel, start) == markerTerminal) {
                ExpressionNode resolved = ExpressionNode.deepClone(expressionNodePool, template.getAst());
                resolveLateralCountTemplateLeaves(resolved, translatingModel, innerVirtualModel, baseModel, markerAlias, translatingColumn.getAlias());
                lateralCountTemplateMap.put(translatingColumn.getAlias(), resolved);
            }
        }
    }

    private void resolveLateralCountTemplateLeaves(
            ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            CharSequence selfName,
            CharSequence selfAlias
    ) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == LITERAL) {
            if (Chars.equalsIgnoreCase(node.token, selfName)) {
                node.token = selfAlias;
                return;
            }
            CharSequence alias = translatingModel.getColumnNameToAliasMap().get(node.token);
            if (alias == null) {
                alias = createColumnAlias(node.token, translatingModel);
                addColumnToTranslatingModel(
                        queryColumnPool.next().of(
                                alias,
                                expressionNodePool.next().of(LITERAL, node.token, 0, node.position),
                                false
                        ),
                        translatingModel,
                        innerVirtualModel,
                        baseModel
                );
            }
            node.token = alias;
            return;
        }
        if (node.paramCount < 3) {
            resolveLateralCountTemplateLeaves(node.lhs, translatingModel, innerVirtualModel, baseModel, selfName, selfAlias);
            resolveLateralCountTemplateLeaves(node.rhs, translatingModel, innerVirtualModel, baseModel, selfName, selfAlias);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                resolveLateralCountTemplateLeaves(node.args.getQuick(i), translatingModel, innerVirtualModel, baseModel, selfName, selfAlias);
            }
        }
    }

    private void resolveLateralCountTemplates(
            IQueryModel model,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        lateralCountCarrierRefCounts.clear();
        lateralCountTemplateMap.clear();
        ObjList<QueryColumn> templates = model.getLateralCountTemplates();
        for (int i = 0, n = templates.size(); i < n; i++) {
            QueryColumn template = templates.getQuick(i);
            CharSequence name = template.getAlias();
            if (Chars.startsWith(name, LATERAL_COUNT_MARKER_PREFIX)) {
                resolveLateralCountTemplateByProvenance(template, translatingModel, innerVirtualModel, baseModel);
                continue;
            }
            CharSequence alias = translatingModel.getColumnNameToAliasMap().get(name);
            if (alias == null) {
                int dot = Chars.indexOfLastUnquoted(name, '.');
                if (dot > -1) {
                    alias = translatingModel.getColumnNameToAliasMap().get(name, dot + 1, name.length());
                }
            }
            // a template leaf is not visible in this scope; keep uncompensated NULL semantics
            if (!isLateralCountTemplateResolvable(template.getAst(), translatingModel, innerVirtualModel, baseModel, name)) {
                continue;
            }
            if (alias == null) {
                alias = resolveLateralCountWhereOnlyRef(translatingModel, innerVirtualModel, baseModel, template);
            }
            if (alias == null) {
                continue;
            }
            ExpressionNode resolved = ExpressionNode.deepClone(expressionNodePool, template.getAst());
            resolveLateralCountTemplateLeaves(resolved, translatingModel, innerVirtualModel, baseModel, name, alias);
            lateralCountTemplateMap.put(alias, resolved);
        }
        templates.clear();
    }

    private CharSequence resolveLateralCountWhereOnlyRef(
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            QueryColumn template
    ) throws SqlException {
        final CharSequence name = template.getAlias();
        final int dot = Chars.indexOfLastUnquoted(name, '.');
        if (!hasLiteralRef(baseModel.getWhereClause(), name, dot)
                || !isResolvableColumn(baseModel, innerVirtualModel, name, dot)) {
            return null;
        }
        final ExpressionNode ast = template.getAst();
        final CharSequence alias = createColumnAlias(name, translatingModel);
        addColumnToTranslatingModel(
                queryColumnPool.next().of(
                        alias,
                        expressionNodePool.next().of(LITERAL, name, 0, ast != null ? ast.position : 0),
                        false
                ),
                translatingModel,
                innerVirtualModel,
                baseModel
        );
        return alias;
    }

    private void resolveNamedWindowReference(WindowExpression ac, IQueryModel model) throws SqlException {
        CharSequence windowName = ac.getWindowName();
        WindowExpression namedWindow = lookupNamedWindow(model, windowName);
        if (namedWindow == null) {
            throw SqlException.$(ac.getWindowNamePosition(), "window '").put(windowName).put("' is not defined");
        }
        ac.copySpecFrom(namedWindow, expressionNodePool);
        ac.setResolvedWindow(windowName, namedWindow.getAnchorKind() != WindowExpression.ANCHOR_KIND_NONE);
    }

    /**
     * Resolves all named window references in the model tree by copying the spec
     * from the named window definition into each referencing WindowExpression.
     * Called between validateNoWindowFunctionsInWhereClauses and rewriteSelectClause
     * so the optimizer sees fully populated partition-by / order-by lists before
     * dedup, ORDER BY propagation, or literal emission.
     */
    private void resolveNamedWindows(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        // Window expressions only exist in bottomUpColumns (topDownColumns only contain LITERALs)
        ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression()) {
                WindowExpression ac = (WindowExpression) qc;
                if (ac.isNamedWindowReference()) {
                    resolveNamedWindowReference(ac, model);
                }
            }
            // Resolve named window references inside nested expressions (e.g., sum(row_number() OVER w) OVER ())
            resolveNamedWindowsInExpr(qc.getAst(), model);
        }

        // recurse into nested, join, and union models
        IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            resolveNamedWindows(nested);
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            resolveNamedWindows(joinModels.getQuick(i));
        }
        IQueryModel union = model.getUnionModel();
        if (union != null) {
            resolveNamedWindows(union);
        }
    }

    private void resolveNamedWindowsInExpr(ExpressionNode node, IQueryModel model) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.windowExpression != null && node.windowExpression.isNamedWindowReference()) {
            resolveNamedWindowReference(node.windowExpression, model);
        }
        if (node.paramCount < 3) {
            resolveNamedWindowsInExpr(node.lhs, model);
            resolveNamedWindowsInExpr(node.rhs, model);
        } else {
            for (int i = 0, n = node.paramCount; i < n; i++) {
                resolveNamedWindowsInExpr(node.args.getQuick(i), model);
            }
        }
    }

    private void resolveWindowInheritance(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        LowerCaseCharSequenceObjHashMap<WindowExpression> namedWindows = model.getNamedWindows();
        if (namedWindows.size() > 0) {
            ObjList<CharSequence> keys = namedWindows.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                CharSequence windowName = keys.getQuick(i);
                WindowExpression window = namedWindows.get(windowName);
                if (window != null && window.hasBaseWindow()) {
                    IntHashSet visited = intHashSetPool.next();
                    resolveWindowInheritanceChain(model, window, visited);
                }
            }
        }

        // recurse into nested, join, and union models
        IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            resolveWindowInheritance(nested);
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            resolveWindowInheritance(joinModels.getQuick(i));
        }
        IQueryModel union = model.getUnionModel();
        if (union != null) {
            resolveWindowInheritance(union);
        }
    }

    private void resolveWindowInheritanceChain(
            IQueryModel model,
            WindowExpression window,
            IntHashSet visited
    ) throws SqlException {
        if (!window.hasBaseWindow()) {
            return;
        }

        // Cycle detection using the base window name position as unique key
        int pos = window.getBaseWindowNamePosition();
        if (visited.contains(pos)) {
            throw SqlException.$(pos, "circular window reference");
        }
        visited.add(pos);

        CharSequence baseName = window.getBaseWindowName();
        WindowExpression baseWindow = model.getNamedWindows().get(baseName);
        if (baseWindow == null) {
            throw SqlException.$(pos, "window '").put(baseName).put("' is not defined");
        }

        // Recursively resolve the base window first if it also inherits
        if (baseWindow.hasBaseWindow()) {
            resolveWindowInheritanceChain(model, baseWindow, visited);
        }

        // Merge the base spec into the child
        mergeWindowSpec(window, baseWindow);

        // Clear the base reference — inheritance is now resolved
        window.setBaseWindowName(null, 0);
    }

    /**
     * Resolves column prefixes in WINDOW JOIN RANGE BETWEEN bound expressions.
     * Strips the master table prefix and rejects the slave table prefix with an error.
     * <p>
     * This method only processes children of FUNCTION/OPERATION/SET_OPERATION nodes,
     * so the caller must apply {@link #rewriteWindowJoinBoundLiteral} to the root node
     * first to handle the case where the bound expression is a bare column reference.
     */
    private void resolveWindowJoinBoundColumns(
            ExpressionNode node,
            IQueryModel masterModel,
            IQueryModel slaveModel
    ) throws SqlException {
        if (node == null) {
            return;
        }

        sqlNodeStack.clear();

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                switch (node.type) {
                    case FUNCTION:
                    case OPERATION:
                    case SET_OPERATION:
                        if (node.paramCount < 3) {
                            node.lhs = rewriteWindowJoinBoundLiteral(node.lhs, masterModel, slaveModel);
                            node.rhs = rewriteWindowJoinBoundLiteral(node.rhs, masterModel, slaveModel);
                            if (node.rhs != null) {
                                sqlNodeStack.push(node.rhs);
                            }
                            node = node.lhs;
                        } else {
                            for (int i = 0, n = node.paramCount; i < n; i++) {
                                ExpressionNode arg = rewriteWindowJoinBoundLiteral(node.args.getQuick(i), masterModel, slaveModel);
                                node.args.setQuick(i, arg);
                                if (arg != null && arg.type != LITERAL) {
                                    sqlNodeStack.push(arg);
                                }
                            }
                            node = null;
                        }
                        continue;
                    default:
                        node = null;
                        continue;
                }
            }
            node = sqlNodeStack.poll();
        }
    }

    /**
     * True when the model's output depends only on the set of distinct rows it reads: a GROUP BY or
     * DISTINCT whose columns are all keys (no aggregates), with no LIMIT. Duplicates and row order in its
     * input change nothing in its output.
     */
    private boolean isDistinctKeysConsumer(IQueryModel model) {
        final int type = model.getSelectModelType();
        if ((type != IQueryModel.SELECT_MODEL_GROUP_BY && type != IQueryModel.SELECT_MODEL_DISTINCT)
                || model.getLimitLo() != null
                || model.getLimitHi() != null
                || model.getSampleBy() != null
                || model.getSampleByFill().size() > 0
                || model.getUnionModel() != null) {
            return false;
        }
        final ObjList<QueryColumn> columns = model.getColumns();
        if (columns.size() == 0) {
            return false;
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn qc = columns.getQuick(i);
            if (qc.isWindowExpression() || hasGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), qc.getAst())) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the set of distinct rows the model returns depends only on the set of distinct rows it
     * reads: a row-wise projection or filter over one model, no window function, LIMIT, join, union,
     * LATEST ON or SAMPLE BY.
     */
    private boolean isDistinctPreservingPassThrough(IQueryModel model) {
        final int type = model.getSelectModelType();
        if ((type != IQueryModel.SELECT_MODEL_NONE && type != IQueryModel.SELECT_MODEL_CHOOSE && type != IQueryModel.SELECT_MODEL_VIRTUAL)
                || model.getJoinModels().size() > 1
                || model.getUnionModel() != null
                || model.getLimitLo() != null
                || model.getLimitHi() != null
                || model.getLatestBy().size() > 0
                || model.getSampleBy() != null
                || model.getTableNameExpr() != null) {
            return false;
        }
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (columns.getQuick(i).isWindowExpression()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Keeps every grouping key of a group by sub-query in its projection, so pruning cannot collapse the
     * keyed group by into a scalar aggregate or merge groups an aggregate or a duplicate-sensitive consumer
     * would tell apart. The exception: the rows reach a consumer that only needs their distinct values
     * (a DISTINCT, or a GROUP BY without aggregates, through row-wise models), and the parent selects
     * only keys of this group by. Then the distinct values of the selected keys over the groups are the
     * distinct values of the selected keys over the rows, so the keys nothing reads are dropped and the
     * group by runs on the selected keys alone (e.g. {@code SELECT DISTINCT sym FROM a} over a
     * {@code GROUP BY minute, sym} groups by sym only).
     */
    private void retainGroupByKeysAsTopDownColumns(IQueryModel model, boolean distinctKeysOnly) {
        if (distinctKeysOnly && canDropUnreadGroupByKeys(model)) {
            return;
        }
        retainGroupByKeysAsTopDownColumns(model);
    }

    private boolean canDropUnreadGroupByKeys(IQueryModel model) {
        if (model.getSelectModelType() != IQueryModel.SELECT_MODEL_GROUP_BY
                // A query kept whole (the read of a view, see setSubQueryKeptWhole()) computes every grouping
                // key: the view's column checks assume it, see isGroupingKey() and emitKeptWholeProjection().
                || isSubQueryKeptWhole
                // another reader (the outer side of a JOIN LATERAL) may read the keys this consumer does not
                || model.hasSharedRefs()
                || model.getLimitLo() != null
                || model.getLimitHi() != null
                || model.getSampleBy() != null
                || model.getSampleByFill().size() > 0
                || model.getUnionModel() != null
                || model.getWhereClause() != null
                || model.getGroupBy().size() > 0) {
            return false;
        }
        final ObjList<QueryColumn> topDown = model.getTopDownColumns();
        if (topDown.size() == 0) {
            return false;
        }
        for (int i = 0, n = topDown.size(); i < n; i++) {
            final QueryColumn qc = topDown.getQuick(i);
            if (qc.isWindowExpression() || hasGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), qc.getAst())) {
                return false;
            }
        }
        return true;
    }

    // Adds every non-aggregate grouping key of a GROUP BY model to its top-down column list, so that
    // top-down column pruning cannot drop the keys that define the grouping. Runs only when the model
    // already has top-down columns, i.e. when it is a sub-query whose projection will be pruned; for a
    // top level model the top-down list is empty and the bottom-up projection is used verbatim, so there
    // is nothing to protect. addTopDownColumn() dedupes by alias, making repeated calls idempotent.
    // A HORIZON JOIN model with aggregates groups by its non-aggregate columns as well. For it, the
    // method retains the grouping columns that retainHorizonGroupingColumns() recorded: every
    // non-aggregate column that the projection above the model references. They include hidden keys,
    // such as those that moveOrderByFunctionsIntoOuterSelect() adds for an ORDER BY expression over a
    // column that the select list does not output. Once a parent query drops the ORDER BY, nothing
    // references such a key, and pruning it would merge the groups that it splits. A HORIZON JOIN
    // without aggregates has no grouping columns, so the method retains nothing for it.
    private void retainGroupByKeysAsTopDownColumns(IQueryModel model) {
        if (model.getTopDownColumns().size() == 0) {
            return;
        }
        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY) {
            final ObjList<QueryColumn> bottomUpColumns = model.getBottomUpColumns();
            for (int i = 0, n = bottomUpColumns.size(); i < n; i++) {
                QueryColumn qc = bottomUpColumns.getQuick(i);
                if (qc.getAst().type != FUNCTION || !functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token)) {
                    model.addTopDownColumn(qc, qc.getAlias());
                    // every read needs the keys
                    recordKeptWholeOrigins(model, qc.getAlias(), null);
                }
            }
        } else if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_HORIZON_JOIN) {
            final ObjList<QueryColumn> groupingColumns = model.getHorizonJoinContext().getGroupingColumns();
            for (int i = 0, n = groupingColumns.size(); i < n; i++) {
                QueryColumn qc = groupingColumns.getQuick(i);
                model.addTopDownColumn(qc, qc.getAlias());
                recordKeptWholeOrigins(model, qc.getAlias(), null);
            }
        }
    }

    private void retainHorizonGroupingColumns(IQueryModel horizonModel, IQueryModel projectionModel) {
        // The horizon model also holds temporary input columns for expression validation. Only
        // columns the output references are grouping keys: retaining the inputs of a key such as
        // qty + offset would split groups that the expression intentionally combines.
        final ObjList<QueryColumn> groupingColumns = horizonModel.getHorizonJoinContext().getGroupingColumns();
        final ObjList<QueryColumn> projection = projectionModel.getBottomUpColumns();
        sqlNodeStack.clear();
        for (int i = 0, n = projection.size(); i < n; i++) {
            sqlNodeStack.push(projection.getQuick(i).getAst());
        }
        while (!sqlNodeStack.isEmpty()) {
            ExpressionNode node = sqlNodeStack.pop();
            if (node.type == LITERAL) {
                QueryColumn qc = horizonModel.getAliasToColumnMap().get(node.token);
                if (qc != null && (qc.getAst().type != FUNCTION || !functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token))) {
                    groupingColumns.add(qc);
                }
            } else if (node.paramCount > 2) {
                for (int i = 0; i < node.paramCount; i++) {
                    sqlNodeStack.push(node.args.getQuick(i));
                }
            } else {
                if (node.lhs != null) {
                    sqlNodeStack.push(node.lhs);
                }
                if (node.rhs != null) {
                    sqlNodeStack.push(node.rhs);
                }
            }
        }
    }

    // Rewrite:
    // sum(x*10) into sum(x) * 10, etc.
    // sum(x+10) into sum(x) + count(x)*10
    // sum(x-10) into sum(x) - count(x)*10
    private ExpressionNode rewriteAggregate(ExpressionNode agg, IQueryModel model) {
        if (agg == null) {
            return null;
        }

        ExpressionNode op = agg.rhs;
        if (
                op != null
                        && agg.type == FUNCTION
                        && functionParser.getFunctionFactoryCache().isGroupBy(agg.token)
                        && Chars.equalsIgnoreCase("sum", agg.token)
                        && op.type == OPERATION
                        && op.paramCount == 2
        ) {
            if (Chars.equals(op.token, '*')) { // sum(x*10) == sum(x)*10
                if (isIntegerConstant(op.rhs) && isSimpleIntegerColumn(op.lhs, model)) {
                    agg.rhs = op.lhs;
                    op.lhs = agg;
                    return op;
                } else if (isIntegerConstant(op.lhs) && isSimpleIntegerColumn(op.rhs, model)) {
                    agg.rhs = op.rhs;
                    op.rhs = agg;
                    return op;
                }
            } else if (Chars.equals(op.token, '+') || Chars.equals(op.token, '-')) { // sum(x+10) == sum(x)+count(x)*10 , sum(x-10) == sum(x)-count(x)*10
                if (isIntegerConstant(op.rhs)) {
                    return pushOperationOutsideAgg(agg, op, op.lhs, op.rhs, model);
                } else if (isIntegerConstant(op.lhs)) {
                    return pushOperationOutsideAgg(agg, op, op.rhs, op.lhs, model);
                }
            }
        }

        return agg;
    }

    /**
     * Recursively rewrites all column references from one name to another.
     * Handles both simple names ("ts") and qualified names ("v.ts").
     */
    private void rewriteColumnReferences(ExpressionNode node, CharSequence from, CharSequence to) {
        if (node == null) {
            return;
        }
        if (node.type == LITERAL && matchesColumnName(node.token, from)) {
            node.token = rewriteColumnToken(node.token, to);
        }
        if (node.paramCount < 3) {
            rewriteColumnReferences(node.lhs, from, to);
            rewriteColumnReferences(node.rhs, from, to);
        } else {
            ObjList<ExpressionNode> args = node.args;
            for (int i = 0, n = args.size(); i < n; i++) {
                rewriteColumnReferences(args.getQuick(i), from, to);
            }
        }
    }

    /**
     * Rewrites a column token to a new name, preserving any table prefix.
     * "ts" -> "timestamp", "v.ts" -> "v.timestamp"
     * If 'to' is already qualified (contains a dot), return it as-is to avoid double-qualification.
     */
    private CharSequence rewriteColumnToken(CharSequence token, CharSequence to) {
        // If 'to' is already qualified, return it as-is to avoid double-qualification
        // e.g., rewriting "v.ts" to "t.timestamp" should return "t.timestamp", not "v.t.timestamp"
        if (Chars.lastIndexOf(to, 0, to.length(), '.') >= 0) {
            return to;
        }

        int dotIndex = Chars.lastIndexOf(token, 0, token.length(), '.');
        if (dotIndex >= 0 && dotIndex < token.length() - 1) {
            // Qualified name: preserve prefix and replace suffix
            CharSequence prefix = token.subSequence(0, dotIndex + 1);
            CharacterStoreEntry entry = characterStore.newEntry();
            entry.put(prefix);
            entry.put(to);
            return entry.toImmutable();
        } else {
            // Simple name: just replace
            return to;
        }
    }

    // This rewrite should be invoked before the select rewrite!
    // Rewrites the following:
    // select count(constant) ... -> select count() ...
    private void rewriteCount(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        if (model.getModelType() == IQueryModel.SELECT_MODEL_CHOOSE) {
            final ObjList<QueryColumn> columns = model.getBottomUpColumns();
            int columnCount = columns.size();

            for (int i = 0; i < columnCount; i++) {
                ExpressionNode expr = columns.getQuick(i).getAst();
                if (isCountKeyword(expr.token) && expr.paramCount == 1) {
                    if (expr.rhs.type == CONSTANT && !isNullKeyword(expr.rhs.token)) {
                        // erase constant
                        expr.rhs = null;
                        expr.paramCount = 0;
                    }
                }
            }
        }
        rewriteCount(model.getNestedModel());
        rewriteCount(model.getUnionModel());

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteCount(joinModels.getQuick(i));
        }
    }

    /**
     * Rewrites expressions such as:
     * <pre>
     * SELECT count_distinct(s) FROM tab WHERE s like '%a';
     * </pre>
     * into more parallel-friendly:
     * <pre>
     * SELECT count(*) FROM (SELECT s FROM tab WHERE s like '%a' AND s IS NOT NULL GROUP BY s);
     * </pre>
     */
    private void rewriteCountDistinct(IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        final IQueryModel nested = model.getNestedModel();
        ExpressionNode countDistinctExpr;

        if (
                nested != null
                        && nested.isOptimisable()
                        && nested.getNestedModel() == null
                        && nested.getTableName() != null
                        && model.getColumns().size() == 1
                        && (countDistinctExpr = model.getColumns().getQuick(0).getAst()).type == FUNCTION
                        && Chars.equalsIgnoreCase("count_distinct", countDistinctExpr.token)
                        && countDistinctExpr.paramCount == 1
                        && countDistinctExpr.rhs != null
                        && countDistinctExpr.rhs.type != CONSTANT
                        && !isSymbolColumn(countDistinctExpr, nested) // don't rewrite for symbol column because there's a separate optimization in count_distinct
                        && model.getJoinModels().size() == 1
                        && model.getWhereClause() == null
                        && model.getSampleBy() == null
                        && model.getGroupBy().size() == 0
        ) {
            ExpressionNode distinctExpr = countDistinctExpr.rhs;

            ExpressionNode nullExpr = expressionNodePool.next();
            nullExpr.type = CONSTANT;
            nullExpr.token = "null";
            nullExpr.precedence = 0;

            OperatorExpression neqOp = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("!=");
            ExpressionNode node = expressionNodePool.next().of(OPERATION, neqOp.operator.token, neqOp.precedence, 0);
            node.paramCount = 2;
            node.lhs = nullExpr;
            node.rhs = distinctExpr;

            IQueryModel middle = queryModelPool.next();
            middle.setSelectModelType(IQueryModel.SELECT_MODEL_GROUP_BY);
            if (nested.hasSharedRefs()) {
                IQueryModel filterLayer = queryModelPool.next();
                filterLayer.setNestedModel(nested);
                filterLayer.setWhereClause(node);
                middle.setNestedModel(filterLayer);
            } else {
                middle.setNestedModel(nested);
                nested.setWhereClause(concatFilters(configuration.getCairoSqlLegacyOperatorPrecedence(), expressionNodePool, nested.getWhereClause(), node));
            }
            model.setNestedModel(middle);

            CharSequence innerAlias = createColumnAlias(distinctExpr.token, middle, true);
            QueryColumn qc = queryColumnPool.next().of(innerAlias, distinctExpr);
            middle.addBottomUpColumn(qc);
            middle.addGroupBy(distinctExpr);

            countDistinctExpr.token = "count";
            countDistinctExpr.paramCount = 0;
            countDistinctExpr.rhs = null;
        }

        if (nested != null) {
            rewriteCountDistinct(nested);
        }

        final IQueryModel union = model.getUnionModel();
        if (union != null) {
            rewriteCountDistinct(union);
        }

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteCountDistinct(joinModels.getQuick(i));
        }
    }

    /**
     * Rewrites "select distinct a,b,c from tab" into "select a,b,c from (select a,b,c,d,count() from tab)".
     * We will not rewrite distinct of group-by or windows functions.
     *
     * @param model input model, it will be validated for the rewrite possibility. If rewrite is impossible,
     *              the input model will be returned verbatim.
     * @return either the input model or newly rewritten model.
     */
    private IQueryModel rewriteDistinct(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return model;
        }

        if (model.isDistinct()
                && !model.hasGroupingSets()
                && (model.getNestedModel() == null || !model.getNestedModel().hasGroupingSets())
                && configuration.isSqlDistinctGroupByRewriteEnabled()) {
            // bingo
            // create wrapper models
            final IQueryModel wrapperNested = queryModelPool.next();
            wrapperNested.setNestedModel(model);
            final IQueryModel wrapperModel = queryModelPool.next();
            wrapperModel.setNestedModel(wrapperNested);

            final ObjList<QueryColumn> bottomUpColumns = model.getBottomUpColumns();
            // Columns might be aliased, if they are, we have to create a new
            // column instance. We also check if we should abandon the rewrite
            // in case we find it counterproductive
            boolean abandonRewrite = false;
            for (int i = 0, n = bottomUpColumns.size(); i < n; i++) {
                final QueryColumn qc = bottomUpColumns.getQuick(i);
                final ExpressionNode ast = qc.getAst();
                final CharSequence alias = qc.getAlias();
                if (qc.isWindowExpression() || (ast.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(ast.token))) {
                    abandonRewrite = true;
                    break;
                }
                if (alias == ast.token && ast.type != FUNCTION && ast.type != ARRAY_ACCESS && ast.type != ARRAY_CONSTRUCTOR) {
                    wrapperModel.addBottomUpColumn(qc);
                } else {
                    final QueryColumn reference = queryColumnPool.next().of(alias, nextLiteral(alias), qc.isIncludeIntoWildcard());
                    reference.setGenerated(qc.isGenerated());
                    wrapperModel.addBottomUpColumn(reference);
                }
            }

            if (!abandonRewrite) {
                // remove the distinct flag, model is no longer that
                model.setDistinct(false);

                // if we add "count" aggregate we will transform our model pair into
                // simple group by with an extra column, that wasn't requested. But,
                // it is a good start.

                final ExpressionNode countAst = expressionNodePool.next();
                countAst.token = "count";
                countAst.paramCount = 0;
                countAst.type = FUNCTION;

                final QueryColumn countColumn = queryColumnPool.next();
                countColumn.of(
                        createColumnAlias("count", model),
                        countAst,
                        false,
                        -1
                );
                model.getBottomUpColumns().add(countColumn);

                // move model attributes to the wrapper
                wrapperModel.setAlias(model.getAlias());
                wrapperModel.setTimestamp(model.getTimestamp());
                wrapperNested.setAlias(model.getAlias());
                wrapperNested.setTimestamp(model.getTimestamp());

                // before dispatching our rewrite, make sure our sub-query has also been re-written
                // the immediate "nested" model is part of the "distinct" pair or model, we skip rewriting that
                // and move onto its nested model.
                IQueryModel oldDistNN = model.getNestedModel().getNestedModel();
                model.getNestedModel().setNestedModel(rewriteDistinct(oldDistNN));

                // if the model has a union, we need to move this union to the wrapper and rewrite it
                IQueryModel oldDistWrapUnion = model.getUnionModel();
                wrapperModel.setUnionModel(rewriteDistinct(oldDistWrapUnion));
                wrapperModel.setSetOperationType(model.getSetOperationType());
                // also clear the union on the model we just wrapped
                model.setUnionModel(null);
                model.setSetOperationType(IQueryModel.SET_OPERATION_UNION_ALL);

                IQueryModel result = replaceAndTransferDependents(model, wrapperModel);
                // the wrapped model stays in the tree and is the only scope where the
                // lateral count carrier columns remain visible
                if (wrapperModel.isLateralCountCoalesceRequired()) {
                    model.setLateralCountCoalesceRequired(true);
                    model.setLateralCountCoalesceGuard(wrapperModel.getLateralCountCoalesceGuard());
                    ObjList<QueryColumn> lateralCountTemplates = wrapperModel.getLateralCountTemplates();
                    for (int i = 0, n = lateralCountTemplates.size(); i < n; i++) {
                        model.addLateralCountTemplate(lateralCountTemplates.getQuick(i));
                    }
                    lateralCountTemplates.clear();
                    wrapperModel.setLateralCountCoalesceRequired(false);
                    wrapperModel.setLateralCountCoalesceGuard(null);
                }
                return result;
            }
        }

        // recurse into the model hierarchy
        IQueryModel oldDistNested = model.getNestedModel();
        model.setNestedModel(rewriteDistinct(oldDistNested));

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            IQueryModel oldJm = joinModels.getQuick(i);
            joinModels.setQuick(i, rewriteDistinct(oldJm));
        }

        IQueryModel oldDistUnion = model.getUnionModel();
        model.setUnionModel(rewriteDistinct(oldDistUnion));

        return model;
    }

    // push aggregate function calls to group by model, replace key column expressions with group by aliases
    // raise error if raw column usage doesn't match one of expressions on group by list
    private ExpressionNode rewriteGroupBySelectExpression(
            final @Transient ExpressionNode topLevelNode,
            IQueryModel groupByModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases
    ) throws SqlException {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        ExpressionNode temp = replaceIfGroupByExpressionOrAggregate(topLevelNode, groupByModel, groupByNodes, groupByAliases);
        if (temp != topLevelNode) {
            return temp;
        }

        ExpressionNode node = topLevelNode;

        while (!sqlNodeStack.isEmpty() || node != null) {
            if (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        temp = replaceIfGroupByExpressionOrAggregate(node.rhs, groupByModel, groupByNodes, groupByAliases);
                        if (node.rhs == temp) {
                            sqlNodeStack.push(node.rhs);
                        } else {
                            node.rhs = temp;
                        }
                    }

                    if (node.lhs != null) {
                        temp = replaceIfGroupByExpressionOrAggregate(node.lhs, groupByModel, groupByNodes, groupByAliases);
                        if (temp == node.lhs) {
                            node = node.lhs;
                        } else {
                            node.lhs = temp;
                            node = null;
                        }
                    } else {
                        node = null;
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        temp = replaceIfGroupByExpressionOrAggregate(e, groupByModel, groupByNodes, groupByAliases);
                        if (e == temp) {
                            sqlNodeStack.push(e);
                        } else {
                            node.args.setQuick(i, temp);
                        }
                    }

                    ExpressionNode e = node.args.getQuick(0);
                    temp = replaceIfGroupByExpressionOrAggregate(e, groupByModel, groupByNodes, groupByAliases);
                    if (e == temp) {
                        node = e;
                    } else {
                        node.args.setQuick(0, temp);
                        node = null;
                    }
                }
            } else {
                node = sqlNodeStack.poll();
            }
        }

        return topLevelNode;
    }

    private ExpressionNode rewriteLateralCountCompensatedRefs(
            ExpressionNode node,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        if (node == null) {
            return null;
        }
        if (node.type == LITERAL) {
            CharSequence carrierAlias = lateralCountCarrierAliasForRef(node.token, translatingModel, baseModel);
            if (carrierAlias != null) {
                lateralCountCarrierRefCounts.put(
                        carrierAlias,
                        lateralCountCarrierRefCounts.get(carrierAlias) + 1
                );
                node.token = carrierAlias;
                return node;
            }
            CharSequence alias = translatingModel.getColumnNameToAliasMap().get(node.token);
            if (alias == null) {
                if (translatingModel.getAliasToColumnMap().contains(node.token)
                        && columnNotExistsInJoinModels(baseModel, node.token)) {
                    return node;
                }
                alias = createColumnAlias(node.token, translatingModel);
                addColumnToTranslatingModel(
                        queryColumnPool.next().of(
                                alias,
                                expressionNodePool.next().of(LITERAL, node.token, 0, node.position),
                                false
                        ),
                        translatingModel,
                        innerVirtualModel,
                        baseModel
                );
            }
            node.token = alias;
            return node;
        }
        if (node.paramCount < 3) {
            node.lhs = rewriteLateralCountCompensatedRefs(node.lhs, translatingModel, innerVirtualModel, baseModel);
            node.rhs = rewriteLateralCountCompensatedRefs(node.rhs, translatingModel, innerVirtualModel, baseModel);
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                node.args.setQuick(i, rewriteLateralCountCompensatedRefs(node.args.getQuick(i), translatingModel, innerVirtualModel, baseModel));
            }
        }
        return node;
    }

    /**
     * For queries on tables with designated timestamp, no where clause and no order by or order by ts only :
     * <p>
     * For example:
     * select a,b from X limit -10 -> select a,b from (select * from X order by ts desc limit 10) order by ts asc
     * select a,b from X order by ts limit -10 -> select a,b  from (select * from X order by ts desc limit 10) order by ts asc
     * select a,b from X order by ts desc limit -10 -> select a,b from (select * from X order by ts asc limit 10) order by ts desc
     *
     * @param model input model
     */
    private void rewriteMultipleTermLimitedOrderByPart1(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        if (
                model.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE
                        && model.getNestedModel() != null
                        && model.getNestedModel().isOptimisable()
                        && model.getNestedModel().getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                        && model.getNestedModel().getOrderBy() != null
                        && model.getNestedModel().getOrderBy().size() > 1
                        && model.getNestedModel().getTimestamp() != null
                        && model.getLimitLo() != null
                        && model.getLimitHi() == null
                        && Chars.equals(model.getLimitLo().token, '-')
        ) {
            IQueryModel nested = model.getNestedModel();

            int firstOrderByDir = nested.getOrderByDirection().get(0);
            if (firstOrderByDir != IQueryModel.ORDER_DIRECTION_ASCENDING) {
                return;
            }

            ExpressionNode firstOrderByArg = nested.getOrderBy().get(0);

            if (!Chars.equalsIgnoreCase(firstOrderByArg.token, nested.getTimestamp().token)) {
                return;
            }

            // we want to push down a limited reverse scan, and then sort into the intended ordering afterward

            // first, copy the order by up
            for (int i = 0, n = nested.getOrderBy().size(); i < n; i++) {
                model.addOrderBy(nested.getOrderBy().get(i), nested.getOrderByDirection().get(i));
            }

            if (nested.hasSharedRefs()) {
                // nested is shared — create a new model with reversed ORDER BY
                // referencing the same table, leave nested untouched
                IQueryModel reversedNested = queryModelPool.next();
                copyTableScan(nested, reversedNested);

                for (int i = 0, n = nested.getOrderBy().size(); i < n; i++) {
                    int orderDirection = nested.getOrderByDirection().get(i) == IQueryModel.ORDER_DIRECTION_DESCENDING
                            ? IQueryModel.ORDER_DIRECTION_ASCENDING : IQueryModel.ORDER_DIRECTION_DESCENDING;
                    reversedNested.addOrderBy(nested.getOrderBy().get(i), orderDirection);
                    reversedNested.getOrderByAdvice().add(nested.getOrderBy().get(i));
                    reversedNested.getOrderByDirectionAdvice().add(orderDirection);
                }
                reversedNested.getOrderByDirection().set(0, IQueryModel.ORDER_DIRECTION_DESCENDING);
                reversedNested.setAllowPropagationOfOrderByAdvice(false);
                reversedNested.setLimit(model.getLimitLo().rhs, null);

                model.setNestedModel(reversedNested);
                model.setLimit(null, null);
                rewriteMultipleTermLimitedOrderByPart1(reversedNested.getNestedModel());
            } else {
                if (nested.getOrderByAdvice().size() == 0) {
                    for (int i = 0, n = nested.getOrderBy().size(); i < n; i++) {
                        nested.getOrderByAdvice().add(nested.getOrderBy().get(i));
                        int orderDirection = nested.getOrderByDirection().get(i) == IQueryModel.ORDER_DIRECTION_DESCENDING ? IQueryModel.ORDER_DIRECTION_ASCENDING : IQueryModel.ORDER_DIRECTION_DESCENDING;
                        nested.getOrderByDirectionAdvice().add(orderDirection);
                        nested.getOrderByDirection().setQuick(i, orderDirection);
                    }
                    nested.getOrderByDirection().set(0, IQueryModel.ORDER_DIRECTION_DESCENDING);
                } else {
                    nested.getOrderByDirectionAdvice().set(0, IQueryModel.ORDER_DIRECTION_DESCENDING);
                }

                nested.setAllowPropagationOfOrderByAdvice(false);
                nested.setLimit(model.getLimitLo().rhs, null);
                model.setLimit(null, null);
                rewriteMultipleTermLimitedOrderByPart1(nested.getNestedModel());
            }
        } else {
            rewriteMultipleTermLimitedOrderByPart1(model.getNestedModel());
        }
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteMultipleTermLimitedOrderByPart1(joinModels.getQuick(i));
        }
        rewriteMultipleTermLimitedOrderByPart1(model.getUnionModel());
    }

    /**
     * Scans for NONE models, basically those that query table and if they have
     * order by descending timestamp only. These models are tagged for the generator
     * to handle the entire pipeline correctly.
     * <p>
     * Additionally, we scan the same models and separately tag them if they
     * ordered by descending timestamp, together with other fields.
     * <p>
     * We go deep and wide, as in include joins and unions.
     *
     * @param model the starting point
     */
    private void rewriteMultipleTermLimitedOrderByPart2(IQueryModel model) {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        if (model.getModelType() == IQueryModel.SELECT_MODEL_NONE || model.getModelType() == IQueryModel.SELECT_MODEL_CHOOSE) {
            boolean orderDescendingByDesignatedTimestampOnly;
            IntList direction = model.getOrderByDirectionAdvice();
            if (direction.size() < 1) {
                orderDescendingByDesignatedTimestampOnly = false;
            } else {
                orderDescendingByDesignatedTimestampOnly = model.getOrderByAdvice().size() == 1
                        && model.getTimestamp() != null
                        && Chars.equalsIgnoreCase(model.getOrderByAdvice().getQuick(0).token, model.getTimestamp().token)
                        && direction.get(0) == IQueryModel.ORDER_DIRECTION_DESCENDING;
            }

            model.setOrderDescendingByDesignatedTimestampOnly(orderDescendingByDesignatedTimestampOnly);
            model.setForceBackwardScan(
                    orderDescendingByDesignatedTimestampOnly || (
                            model.getOrderByAdvice().size() > 1
                                    && model.getTimestamp() != null
                                    && Chars.equalsIgnoreCase(model.getOrderByAdvice().getQuick(0).token, model.getTimestamp().token)
                                    && model.getLimitLo() != null && !Chars.equals(model.getLimitLo().token, '-'))
            );
        }

        rewriteMultipleTermLimitedOrderByPart2(model.getNestedModel());
        rewriteMultipleTermLimitedOrderByPart2(model.getUnionModel());

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        // ignore self
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteMultipleTermLimitedOrderByPart2(joinModels.getQuick(i));
        }
    }

    /**
     * Rewrites order by clause to achieve simple column resolution for model parser.
     * Order by must never reference column that doesn't exist in its own select list.
     * <p>
     * Because order by clause logically executes after "select" it must be able to
     * reference results of arithmetic expression, aggregation function results, arithmetic with
     * aggregation results and window functions. Somewhat contradictory to this order by must
     * also be able to reference columns of table or sub-query that are not even in select clause.
     *
     * @param model inbound model
     * @return outbound model
     * @throws SqlException when column names are ambiguous or not found at all.
     */
    private IQueryModel rewriteOrderBy(final IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return model;
        }
        // find base model and check if there is "group-by" model in between
        // when we are dealing with "group by" model some implicit "order by" columns have to be dropped,
        // However, in the following example
        // select a, b from T order by c
        // ordering does affect query result
        IQueryModel result = model;
        IQueryModel base = model;
        IQueryModel baseParent = model;
        IQueryModel wrapper = null;
        IQueryModel limitModel = model;//bottom-most model which contains limit, order by can't be moved past it
        final int modelColumnCount = model.getBottomUpColumns().size();
        boolean groupByOrDistinct = false;

        while (base.getBottomUpColumns().size() > 0 && !base.isNestedModelIsSubQuery()) {
            baseParent = base;

            final IQueryModel union = base.getUnionModel();
            if (union != null) {
                final IQueryModel rewritten = rewriteOrderBy(union);
                if (rewritten != union) {
                    base.setUnionModel(rewritten);
                }
            }

            base = base.getNestedModel();
            if (base.getLimitLo() != null) {
                limitModel = base;
            }
            final int selectModelType = baseParent.getSelectModelType();
            // A HORIZON JOIN with aggregates groups by its non-aggregate columns, so a hidden
            // ORDER BY column would become an extra grouping key. A HORIZON JOIN without
            // aggregates rejects the column too: generateSelectChoose() can't find it in the
            // metadata of the projection.
            groupByOrDistinct = groupByOrDistinct
                    || selectModelType == IQueryModel.SELECT_MODEL_GROUP_BY
                    || selectModelType == IQueryModel.SELECT_MODEL_DISTINCT
                    || selectModelType == IQueryModel.SELECT_MODEL_HORIZON_JOIN;
        }

        // find out how "order by" columns are referenced
        ObjList<ExpressionNode> orderByNodes = base.getOrderBy();
        int sz = orderByNodes.size();
        if (sz > 0) {
            // for each order by column check how deep we need to go between "model" and "base"
            for (int i = 0; i < sz; i++) {
                final ExpressionNode orderBy = orderByNodes.getQuick(i);
                CharSequence column = orderBy.token;
                int dot = Chars.indexOfLastUnquoted(column, '.');
                // is this a table reference?
                if (dot > -1 || model.getAliasToColumnMap().excludes(column)) {
                    // validate column
                    validateColumnAndGetModelIndex(base, null, column, dot, orderBy.position, false);
                    // good news, our column matched base model
                    // this condition is to ignore order by columns that are not in select and behind group by
                    if (base != model) {
                        // check if column is aliased as either
                        // "x y" or "tab.x y" or "t.x y", where "t" is alias of table "tab"
                        final LowerCaseCharSequenceObjHashMap<CharSequence> map = baseParent.getColumnNameToAliasMap();
                        CharSequence alias = null;
                        int index = map.keyIndex(column);
                        if (index > -1 && dot > -1) {
                            // we have the following that are true:
                            // 1. column does have table alias, e.g. tab.x
                            // 2. column definitely exists
                            // 3. column is _not_ referenced as select tab.x from tab
                            //
                            // lets check if column is referenced as select x from tab
                            // this will determine is column is referenced by select at all
                            index = map.keyIndex(column, dot + 1, column.length());
                        }

                        if (index > -1) {
                            QueryColumn qc = getQueryColumn(baseParent, column, dot);
                            if (qc != null) {
                                index = map.keyIndex(qc.getAst().token);
                            }
                        }

                        if (index < 0) {
                            // we have found alias, rewrite order by column
                            orderBy.token = map.valueAtQuick(index);

                            tempQueryModel = null;
                            tempColumnAlias = null;

                            // if necessary, propagate column to limit model that'll receive order by
                            if (limitModel != baseParent) {
                                CharSequence translatedColumnAlias = getTranslatedColumnAlias(limitModel, baseParent, orderBy.token);
                                if (translatedColumnAlias == null) {
                                    // add column ref to the most-nested model that doesn't have it
                                    alias = SqlUtil.createColumnAlias(characterStore, tempColumnAlias, Chars.indexOfLastUnquoted(tempColumnAlias, '.'), tempQueryModel.getAliasToColumnMap(), tempQueryModel.getAliasSequenceMap(), false);
                                    tempQueryModel.addBottomUpColumn(nextColumn(alias, tempColumnAlias));

                                    // and then push to upper models
                                    IQueryModel m = limitModel;
                                    while (m != tempQueryModel) {
                                        m.addBottomUpColumn(nextColumn(alias));
                                        m = m.getNestedModel();
                                    }

                                    tempQueryModel = null;
                                    tempColumnAlias = null;
                                    orderBy.token = alias;

                                    // if necessary, add external model to maintain output
                                    if (limitModel == model && wrapper == null) {
                                        wrapper = queryModelPool.next();
                                        wrapper.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
                                        for (int j = 0; j < modelColumnCount; j++) {
                                            QueryColumn qc = model.getBottomUpColumns().getQuick(j);
                                            wrapper.addBottomUpColumn(nextColumn(qc.getAlias()));
                                        }
                                        result = wrapper;
                                        wrapper.setNestedModel(model);
                                    }
                                } else {
                                    orderBy.token = translatedColumnAlias;
                                }
                            }
                        } else {
                            if (dot > -1 && !base.getModelAliasIndexes().contains(column, 0, dot)) {
                                throw SqlException.invalidColumn(orderBy.position, column);
                            }

                            // we must attempt to ascend order by column
                            // when we have group-by or distinct model, ascent is not possible
                            if (groupByOrDistinct) {
                                throw SqlException.position(orderBy.position)
                                        .put("ORDER BY expressions must appear in select list. ")
                                        .put("Invalid column: ")
                                        .put(column);
                            } else {
                                if (dot > -1
                                        && base.getModelAliasIndexes().contains(column, 0, dot)
                                        && base.getModelAliasIndexes().size() == 1) {
                                    column = column.subSequence(dot + 1, column.length()); // remove alias
                                    dot = -1;
                                }

                                if (baseParent.getSelectModelType() != IQueryModel.SELECT_MODEL_CHOOSE && baseParent.getSelectModelType() != IQueryModel.SELECT_MODEL_WINDOW_JOIN) {
                                    IQueryModel synthetic = queryModelPool.next();
                                    synthetic.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
                                    for (int j = 0, z = baseParent.getBottomUpColumns().size(); j < z; j++) {
                                        QueryColumn qc = baseParent.getBottomUpColumns().getQuick(j);
                                        if (qc.getAst().type == FUNCTION || qc.getAst().type == OPERATION) {
                                            emitLiterals(qc.getAst(), synthetic, null, baseParent.getNestedModel(), false, false, false);
                                        } else {
                                            synthetic.addBottomUpColumnIfNotExists(qc);
                                        }
                                    }
                                    synthetic.setNestedModel(base);
                                    baseParent.setNestedModel(synthetic);
                                    baseParent = synthetic;

                                    // the column may appear in the list after literals from expressions have been emitted
                                    index = synthetic.getColumnNameToAliasMap().keyIndex(column);

                                    if (index < 0) {
                                        alias = synthetic.getColumnNameToAliasMap().valueAtQuick(index);
                                    }
                                }

                                if (alias == null) {
                                    alias = SqlUtil.createColumnAlias(characterStore, column, dot, baseParent.getAliasToColumnMap(), baseParent.getAliasSequenceMap(), false);
                                    baseParent.addBottomUpColumn(nextColumn(alias, column));
                                }

                                // do we have more than one parent model?
                                if (model != baseParent) {
                                    IQueryModel m = model;
                                    do {
                                        m.addBottomUpColumn(nextColumn(alias));
                                        m = m.getNestedModel();
                                    } while (m != baseParent);
                                }

                                orderBy.token = alias;

                                if (wrapper == null) {
                                    wrapper = queryModelPool.next();
                                    wrapper.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
                                    for (int j = 0; j < modelColumnCount; j++) {
                                        QueryColumn qc = model.getBottomUpColumns().getQuick(j);
                                        wrapper.addBottomUpColumn(nextColumn(qc.getAlias()));
                                    }
                                    result = wrapper;
                                    wrapper.setNestedModel(model);
                                }
                            }
                        }
                    }
                }
                // order by can't be pushed through limit clause because it'll produce bad results
                if (base != baseParent && base != limitModel) {
                    limitModel.addOrderBy(orderBy, base.getOrderByDirection().getQuick(i));
                }
            }

            if (base != model && base != limitModel && !base.hasSharedRefs()) {
                base.clearOrderBy();
            }
        }

        final IQueryModel nested = base.getNestedModel();
        if (nested != null) {
            final IQueryModel rewritten = rewriteOrderBy(nested);
            if (rewritten != nested) {
                base.setNestedModel(rewritten);
            }
        }

        final IQueryModel union2 = base.getUnionModel();
        if (union2 != null) {
            final IQueryModel rewritten = rewriteOrderBy(union2);
            if (rewritten != union2) {
                base.setUnionModel(rewritten);
            }
        }

        ObjList<IQueryModel> joinModels = base.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            // we can ignore result of order by rewrite for because
            // 1. when join model is not a sub-query it will always have all the fields, so order by wouldn't
            //    introduce synthetic model (no column needs to be hidden)
            // 2. when join model is a sub-query it will have nested model, which can be rewritten. Parent model
            //    would remain the same again.
            rewriteOrderBy(joinModels.getQuick(i));
        }

        return replaceAndTransferDependents(model, result);
    }

    /**
     * Replaces references to column index in "order by" clause, such as "... order by 1"
     * with column names. The method traverses "deep" model hierarchy excluding "unions"
     *
     * @param model root model
     * @throws SqlException in case of any SQL syntax issues.
     */
    private void rewriteOrderByPosition(final IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        IQueryModel base = model;
        IQueryModel baseParent = model;
        IQueryModel baseGroupBy = null;
        IQueryModel baseOuter = null;
        IQueryModel baseDistinct = null;
        IQueryModel baseWindowJoin = null;
        // while order by is initially kept in the base model (most inner one)
        // columns used in order by could be stored in one of many models : inner model, group by model, window or outer model
        // here we've to descend and keep track of all of those
        while (base.getBottomUpColumns().size() > 0) {
            // Check if the model contains the full list of selected columns and, thus, can be used as the parent.
            if (!base.isSelectTranslation()) {
                baseParent = base;
            }
            switch (base.getSelectModelType()) {
                case IQueryModel.SELECT_MODEL_DISTINCT:
                    baseDistinct = base;
                    break;
                case IQueryModel.SELECT_MODEL_GROUP_BY:
                    baseGroupBy = base;
                    break;
                case IQueryModel.SELECT_MODEL_WINDOW_JOIN:
                    baseWindowJoin = base;
                    break;
                case IQueryModel.SELECT_MODEL_VIRTUAL:
                case IQueryModel.SELECT_MODEL_CHOOSE:
                    IQueryModel nested = base.getNestedModel();
                    if (nested != null && (nested.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY
                            || nested.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW)) {
                        baseOuter = base;
                    }
                    break;
            }
            base = base.getNestedModel();
        }

        if (baseDistinct != null) {
            baseParent = baseDistinct;
        } else if (baseOuter != null) {
            baseParent = baseOuter;
        } else if (baseGroupBy != null) {
            baseParent = baseGroupBy;
        } else if (baseWindowJoin != null) {
            baseParent = baseWindowJoin;
        }

        ObjList<ExpressionNode> orderByNodes = base.getOrderBy();
        int sz = orderByNodes.size();
        if (sz > 0) {
            // Positional ORDER BY refers to the outermost SELECT projection,
            // not the deepest GROUP BY. The two diverge when an optimisation
            // (e.g. rewriteCountDistinct) lifts an expression into an inner
            // model under a synthetic alias.
            final ObjList<QueryColumn> columns = model.getColumns();
            final int columnCount = columns.size();
            for (int i = 0; i < sz; i++) {
                final ExpressionNode orderBy = orderByNodes.getQuick(i);
                final CharSequence column = orderBy.token;

                // fast check to rule out an obvious non-numeric
                char first = column.charAt(0);
                if (first < '0' || first > '9') {
                    continue;
                }

                try {
                    final int position = Numbers.parseInt(column);
                    if (position < 1 || position > columnCount) {
                        // it could be out of range, or it could be intended as a column name. let's check for a
                        // matching column.
                        if (baseParent.getAliasToColumnMap().get(column) != null) {
                            continue;
                        } else {
                            throw SqlException.$(
                                            orderBy.position,
                                            "order column position is out of range [max="
                                    )
                                    .put(columnCount)
                                    .put(']');
                        }
                    }
                    orderByNodes.setQuick(
                            i,
                            expressionNodePool.next().of(
                                    LITERAL,
                                    columns.get(position - 1).getName(),
                                    -1,
                                    orderBy.position
                            )
                    );
                } catch (NumericException e) {
                    // fallback when not a valid numeric
                }
            }
        }

        IQueryModel nested = base.getNestedModel();
        if (nested != null) {
            rewriteOrderByPosition(nested);
        }

        ObjList<IQueryModel> joinModels = base.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            // we can ignore result of order by rewrite for because
            // 1. when join model is not a sub-query it will always have all the fields, so order by wouldn't
            //    introduce synthetic model (no column needs to be hidden)
            // 2. when join model is a sub-query it will have nested model, which can be rewritten. Parent model
            //    would remain the same again.
            rewriteOrderByPosition(joinModels.getQuick(i));
        }
    }

    private void rewriteOrderByPositionForUnionModels(final IQueryModel model) throws SqlException {
        if (!model.isOptimisable()) {
            return;
        }
        IQueryModel next = model.getUnionModel();
        if (next != null) {
            doRewriteOrderByPositionForUnionModels(model, model, next);
        }

        // Every branch, not only the first, can read a set operation of its own through its
        // nested or join models.
        for (IQueryModel branch = model; branch != null; branch = branch.getUnionModel()) {
            next = branch.getNestedModel();
            if (next != null) {
                rewriteOrderByPositionForUnionModels(next);
            }

            ObjList<IQueryModel> joinModels = branch.getJoinModels();
            for (int i = 1, n = joinModels.size(); i < n; i++) {
                rewriteOrderByPositionForUnionModels(joinModels.getQuick(i));
            }
        }
    }

    /**
     * Substitutes the projection subquery a PIVOT reads into the PIVOT's inner GROUP BY, the plan a hand
     * rewrite gets by moving the GROUP BY into the subquery. The inner model reads
     * {@code source -> projection -> from}, where source is the {@code SELECT * FROM (subquery) [WHERE ...]}
     * model the PIVOT clause follows and projection is the subquery's select list. The returned model
     * has the inner model's columns and the source's WHERE (which holds the pushed-down pivot IN filter),
     * each with the projection's expressions in place of the references to them, and reads the
     * projection's FROM directly. Rows, groups and aggregate arguments are the same, so every pivot cell
     * aggregates the same values; only the plan changes (the GROUP BY can now run in parallel).
     * <p>
     * Returns null, leaving the PIVOT as it is, unless the source only filters, the projection only
     * computes row-wise expressions over a FROM without joins (no aggregates, window or cursor functions,
     * sub-queries, wildcards, table-qualified columns, DISTINCT, joins, LIMIT, ORDER BY, LATEST ON, SAMPLE BY, unions or designated timestamp
     * clauses), every reference resolves to a projected column, every projected column is referenced, and
     * no non-trivial projected expression is referenced more than once (so nothing is evaluated more
     * often than before).
     */
    private IQueryModel fusePivotSource(IQueryModel innerModel) throws SqlException {
        final IQueryModel source = innerModel.getNestedModel();
        if (!isPlainPivotPassThrough(source) || source.getBottomUpColumns().size() > 0 || source.isCteModel()) {
            return null;
        }
        final IQueryModel projection = source.getNestedModel();
        if (!isPlainPivotPassThrough(projection) || projection.getBottomUpColumns().size() == 0 || projection.getWhereClause() != null) {
            return null;
        }
        final IQueryModel from = projection.getNestedModel();
        if (!isPlainPivotFuseFrom(from)) {
            // the filter pushed below the projection must mean what it meant above it: only a table,
            // with nothing (SAMPLE BY, FILL, LIMIT, ...) a later rewrite could put between the filter and
            // the rows
            return null;
        }

        final ObjList<QueryColumn> projected = projection.getBottomUpColumns();
        pivotFuseAliasMap.clear();
        pivotFuseRefCounts.clear();
        for (int i = 0, n = projected.size(); i < n; i++) {
            final QueryColumn qc = projected.getQuick(i);
            final CharSequence alias = qc.getAlias();
            if (alias == null || qc.isWindowExpression() || !isRowWiseExpression(qc.getAst())) {
                return null;
            }
            final CharSequence name = unquote(alias);
            if (pivotFuseAliasMap.keyIndex(name) < 0) {
                // two projected columns with the same name: the reference would be ambiguous
                return null;
            }
            pivotFuseAliasMap.put(name, i);
            pivotFuseRefCounts.add(0);
        }
        for (int i = 0, n = projected.size(); i < n; i++) {
            if (referencesOtherProjectedAlias(projected.getQuick(i).getAst(), i, projected)) {
                // bid * 2 AS b2x, b2x + 1 AS b3: b2x resolves to the projected alias, which the FROM the
                // substituted expression moves to does not have
                return null;
            }
        }

        pivotFuseSourceAlias = source.getAlias() != null ? unquote(source.getAlias().token) : null;
        pivotFuseProjectionAlias = projection.getAlias() != null ? unquote(projection.getAlias().token) : null;
        pivotFuseProjection = projection;
        pivotFuseFailed = false;

        final IQueryModel fused = queryModelPool.next();
        final ObjList<QueryColumn> columns = innerModel.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final QueryColumn qc = columns.getQuick(i);
            final ExpressionNode ast = substitutePivotSourceRefs(ExpressionNode.deepClone(expressionNodePool, qc.getAst()));
            if (pivotFuseFailed) {
                return null;
            }
            fused.addBottomUpColumn(queryColumnPool.next().of(qc.getAlias(), ast));
        }
        ExpressionNode where = null;
        if (source.getWhereClause() != null) {
            where = substitutePivotSourceRefs(ExpressionNode.deepClone(expressionNodePool, source.getWhereClause()));
            if (pivotFuseFailed) {
                return null;
            }
        }
        for (int i = 0, n = pivotFuseRefCounts.size(); i < n; i++) {
            final int refCount = pivotFuseRefCounts.getQuick(i);
            if (refCount == 0) {
                // an unreferenced projected column would no longer be validated (an invalid column in it
                // is an error today)
                return null;
            }
            if (refCount > 1) {
                final int type = projected.getQuick(i).getAst().type;
                if (type != LITERAL && type != CONSTANT) {
                    // evaluating the expression once per reference could change what a non-deterministic
                    // expression returns; keep it in the projection
                    return null;
                }
            }
        }

        // Hints reach the projection's FROM the same way they did through the bypassed models: from the
        // source and the projection, unless the projection is a CTE, which keeps its own hints only.
        if (projection.isCteModel()) {
            fused.setIsCteModel(true);
        } else {
            fused.copyHints(source.getHints());
        }
        fused.copyHints(projection.getHints());
        if (where != null) {
            // the filter sits on a pass-through model over the FROM, as it sat on the source model, and
            // is pushed down into the FROM from there
            final IQueryModel filter = queryModelPool.next();
            filter.setWhereClause(where);
            filter.setNestedModel(from);
            // The filter model has no columns yet: enumerateTableColumns() ran before it existed.
            // rewriteTopLevelLiteralsToFunctions() copies them in only along the statement's top-level
            // nested chain, so a PIVOT in a set-operation branch or on the joined side of a JOIN would
            // reach rewriteSelectClause() with nothing to resolve the fused columns against.
            filter.copyColumnsFrom(from, queryColumnPool, expressionNodePool);
            fused.setNestedModel(filter);
        } else {
            fused.setNestedModel(from);
        }
        return fused;
    }

    // True for a plain table: no clause that a filter pushed onto its rows could end up above, or that a
    // later rewrite (SAMPLE BY, FILL) could put between the filter and the rows.
    private static boolean isPlainPivotFuseFrom(IQueryModel model) {
        return model != null
                && model.getTableNameExpr() != null
                && model.getNestedModel() == null
                && model.getBottomUpColumns().size() == 0
                && model.getJoinModels().size() == 1
                && model.getUnionModel() == null
                && model.getGroupBy().size() == 0
                && model.getOrderBy().size() == 0
                && model.getLatestBy().size() == 0
                && model.getSampleBy() == null
                && model.getSampleByFill().size() == 0
                && model.getSubsample() == null
                && model.getLimitLo() == null
                && model.getLimitHi() == null
                && !model.isDistinct();
    }

    private boolean isPlainPivotPassThrough(IQueryModel model) {
        return model != null
                && model.isOptimisable()
                && model.getTableNameExpr() == null
                && model.getNestedModel() != null
                && model.getJoinModels().size() == 1
                && model.getUnionModel() == null
                && model.getGroupBy().size() == 0
                && model.getOrderBy().size() == 0
                && model.getLatestBy().size() == 0
                && model.getSampleBy() == null
                && model.getSubsample() == null
                && model.getLimitLo() == null
                && model.getLimitHi() == null
                && model.getTimestamp() == null
                && !model.isDistinct()
                && !model.isPivot()
                && model.getPivotForColumns().size() == 0;
    }

    // True when the expression computes one value per row from its row: no aggregate, window or cursor
    // function, no sub-query and no wildcard.
    private boolean isRowWiseExpression(ExpressionNode node) {
        if (node == null) {
            return true;
        }
        if (node.type == ExpressionNode.QUERY || node.queryModel != null || node.windowExpression != null) {
            return false;
        }
        if (node.type == LITERAL && (Chars.endsWith(node.token, '*') || Chars.indexOfLastUnquoted(node.token, '.') > -1)) {
            // a wildcard, or a column qualified by a table alias of the FROM: the alias does not resolve
            // from the model the expression moves to
            return false;
        }
        if (node.type == FUNCTION) {
            final FunctionFactoryCache cache = functionParser.getFunctionFactoryCache();
            if (cache.isGroupBy(node.token) || cache.isWindow(node.token) || cache.isCursor(node.token)) {
                return false;
            }
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (!isRowWiseExpression(node.args.getQuick(i))) {
                return false;
            }
        }
        return isRowWiseExpression(node.lhs) && isRowWiseExpression(node.rhs);
    }

    // True when the expression of projected column self reads another projected column's alias, other
    // than a column projected as itself (bid AS bid names the same value either way).
    private boolean referencesOtherProjectedAlias(ExpressionNode node, int self, ObjList<QueryColumn> projected) {
        if (node == null) {
            return false;
        }
        if (node.type == LITERAL) {
            final int index = pivotFuseAliasMap.get(unquote(node.token));
            if (index < 0 || index == self) {
                return false;
            }
            final ExpressionNode other = projected.getQuick(index).getAst();
            return other.type != LITERAL || !Chars.equalsIgnoreCase(unquote(other.token), unquote(node.token));
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (referencesOtherProjectedAlias(node.args.getQuick(i), self, projected)) {
                return true;
            }
        }
        return referencesOtherProjectedAlias(node.lhs, self, projected) || referencesOtherProjectedAlias(node.rhs, self, projected);
    }

    // Replaces, in place in a cloned tree, each reference to a projected column with a clone of the
    // projected expression. Sets pivotFuseFailed on a reference it cannot resolve or a node it does
    // not know how to move.
    private ExpressionNode substitutePivotSourceRefs(ExpressionNode node) {
        if (node == null || pivotFuseFailed) {
            return node;
        }
        if (node.type == ExpressionNode.QUERY || node.queryModel != null || node.windowExpression != null) {
            pivotFuseFailed = true;
            return node;
        }
        if (node.type == LITERAL) {
            if (Chars.equals(node.token, '*')) {
                // count(*)
                return node;
            }
            CharSequence name = node.token;
            final int dot = Chars.indexOfLastUnquoted(name, '.');
            if (dot > -1) {
                final CharSequence prefix = unquote(name.subSequence(0, dot));
                if (!Chars.equalsIgnoreCaseNc(prefix, pivotFuseSourceAlias) && !Chars.equalsIgnoreCaseNc(prefix, pivotFuseProjectionAlias)) {
                    pivotFuseFailed = true;
                    return node;
                }
                name = name.subSequence(dot + 1, name.length());
            }
            final int index = pivotFuseAliasMap.get(unquote(name));
            if (index < 0) {
                pivotFuseFailed = true;
                return node;
            }
            pivotFuseRefCounts.increment(index);
            // the clone keeps the projected expression's positions, so an error in it is reported where it was
            return ExpressionNode.deepClone(expressionNodePool, pivotFuseProjection.getBottomUpColumns().getQuick(index).getAst());
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            node.args.setQuick(i, substitutePivotSourceRefs(node.args.getQuick(i)));
        }
        node.lhs = substitutePivotSourceRefs(node.lhs);
        node.rhs = substitutePivotSourceRefs(node.rhs);
        return node;
    }

    private IQueryModel rewritePivot(IQueryModel model, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return model;
        }
        final IQueryModel originalModel = model;
        if (model.isPivot()) {
            final IQueryModel innerModel = queryModelPool.next();
            final IQueryModel outerModel = queryModelPool.next();
            final IQueryModel emptyModel = queryModelPool.next();
            IQueryModel oldPivotInnerNested = model.getNestedModel();
            innerModel.setNestedModel(rewritePivot(oldPivotInnerNested, sqlExecutionContext));

            final IQueryModel emptyModel2 = queryModelPool.next();
            emptyModel.setNestedModel(innerModel);
            outerModel.setNestedModel(emptyModel);
            emptyModel2.setNestedModel(outerModel);
            emptyModel2.setAlias(model.getAlias());

            // Step 1: Execute subqueries in PIVOT IN clause (if any) and convert to value lists.
            // Returns total number of pivot columns (Cartesian product of all FOR column values).
            final int totalCombinations = preparePivotForSelectSubquery(model, outerModel, sqlExecutionContext);

            // Step 2: Add GROUP BY columns to both inner model (for grouping) and outer model (for output).
            // These columns will be passed through unchanged from the aggregated inner query.
            rewritePivotGroupByColumns(model, innerModel, outerModel);

            // Step 3: Add FOR column expressions to inner model's SELECT list with generated aliases.
            // Also generates IN filter (e.g., col IN ('a','b','c')) and pushes it to the nested WHERE clause.
            //
            // NOTE: This filter pushdown is debatable - when FOR values don't exist in the data,
            // we return empty rows instead of rows with NULL pivot columns (unlike DuckDB).
            // This behavior is kept for performance reasons. See PivotTest.testPivotWithNoMatchingForValues.
            pushPivotFiltersToInnerModel(model, innerModel);

            // Step 4: Add aggregate expressions (e.g., sum(amount)) to inner model's SELECT list.
            // These are the measures that will be pivoted across the FOR column values.
            addPivotAggregatesToInnerModel(model, innerModel);

            // Step 5: Generate pivoted output columns in outer model using CASE/SWITCH expressions.
            // Creates one column per combination of (FOR values × aggregates).
            // Uses first_not_null() to pick the matching aggregate value, or sum() for count aggregates.
            addPivotColumnsToOuterModel(totalCombinations, model, outerModel);

            // Step 6: when the source is a plain projection subquery, aggregate its rows directly. The
            // projection's expressions replace the references to them in the inner GROUP BY, so the
            // GROUP BY sits on the source's FROM and runs as a parallel GROUP BY, instead of serially
            // over the projection. Each pivot cell still aggregates exactly the same rows.
            if (configuration.isSqlPivotFuseSourceEnabled()) {
                final IQueryModel fused = fusePivotSource(innerModel);
                if (fused != null) {
                    emptyModel.setNestedModel(fused);
                }
            }

            emptyModel2.moveLimitFrom(model);
            emptyModel2.moveOrderByFrom(model);
            emptyModel2.moveSubsampleFrom(model);
            model = emptyModel2;
        } else {
            IQueryModel oldPivotNested = model.getNestedModel();
            model.setNestedModel(rewritePivot(oldPivotNested, sqlExecutionContext));
            for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
                IQueryModel oldJm = model.getJoinModels().getQuick(i);
                model.getJoinModels().set(i, rewritePivot(oldJm, sqlExecutionContext));
            }

            IQueryModel oldPivotUnion = model.getUnionModel();
            model.setUnionModel(rewritePivot(oldPivotUnion, sqlExecutionContext));
        }
        return replaceAndTransferDependents(originalModel, model);
    }

    private void rewritePivotGroupByColumns(IQueryModel model, IQueryModel innerModel, IQueryModel outerModel) throws SqlException {
        ObjList<ExpressionNode> nestedGroupBy = model.getGroupBy();
        pivotAliasMap.clear();
        pivotAliasSequenceMap.clear();
        for (int i = 0, n = nestedGroupBy.size(); i < n; i++) {
            ExpressionNode groupByExpr = nestedGroupBy.getQuick(i);
            if (groupByExpr.type == CONSTANT) {
                throw SqlException.$(groupByExpr.position, "cannot use positional group by inside `PIVOT`");
            } else {
                CharacterStoreEntry entry = characterStore.newEntry();
                groupByExpr.toSink(entry);
                CharSequence alias = SqlUtil.createExprColumnAlias(
                        characterStore,
                        entry.toImmutable(),
                        pivotAliasMap,
                        pivotAliasSequenceMap,
                        configuration.getColumnAliasGeneratedMaxSize(),
                        true
                );
                pivotAliasMap.add(alias);
                innerModel.addBottomUpColumn(queryColumnPool.next().of(alias, groupByExpr));
                outerModel.addBottomUpColumn(queryColumnPool.next().of(alias, expressionNodePool.next().of(LITERAL, alias, 0, groupByExpr.position)));
            }
        }
    }

    /**
     * Recursive. Replaces SAMPLE BY models with GROUP BY + ORDER BY. For now, the rewrite
     * avoids the following:
     * - linear fills
     * - ALIGN TO FIRST OBSERVATION
     * - FROM as a bind variable / function / operation.
     * <p>
     * When "timestamp" column is not explicitly selected, this method has to do
     * a trick to add artificial timestamp to the original model and then wrap the original
     * model into a sub-query, to select all the intended columns but the artificial timestamp.
     * <p>
     * When time zone or offset is specified, an intermediate model is also added.
     *
     * @param model the input model, it is expected to be very early in optimisation process
     *              the typical sample by model consists of two objects, the outer one with the
     *              list of columns and the inner one with sample by clauses
     */
    private IQueryModel rewriteSampleBy(@Nullable IQueryModel model, @Transient SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return model;
        }
        final IQueryModel originalSbModel = model;

        final IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            // "sample by" details will be on the nested model of the query
            final ExpressionNode sampleBy = nested.getSampleBy();
            final ExpressionNode sampleByOffset = nested.getSampleByOffset();
            final ObjList<ExpressionNode> sampleByFill = nested.getSampleByFill();
            final ExpressionNode sampleByTimezoneName = nested.getSampleByTimezoneName() != null && !isUTC(nested.getSampleByTimezoneName().token)
                    ? nested.getSampleByTimezoneName()
                    : null;
            final ExpressionNode sampleByUnit = nested.getSampleByUnit();
            ExpressionNode timestamp = nested.getTimestamp();
            final int sampleByFillSize = sampleByFill.size();
            final ExpressionNode sampleByFrom = nested.getSampleByFrom();
            final ExpressionNode sampleByTo = nested.getSampleByTo();

            if (sampleBy != null && nested.hasGroupingSets() && sampleByOffset == null) {
                throw SqlException.$(sampleBy.position, "SAMPLE BY with grouping sets requires calendar alignment");
            }
            // An interval with a separate unit, such as "$1 d", keeps the query on the legacy SAMPLE BY
            // path, which does not support grouping sets.
            if (sampleBy != null && nested.hasGroupingSets() && sampleByUnit != null) {
                throw SqlException.$(sampleBy.position, "SAMPLE BY with grouping sets requires a constant interval");
            }
            if (sampleBy != null && nested.hasGroupingSets()
                    && sampleByFrom != null && sampleByFrom.type != CONSTANT) {
                throw SqlException.$(sampleByFrom.position, "non-literal FROM bounds are not supported with SAMPLE BY grouping sets");
            }

            boolean isFillNone = true;
            for (int i = 0; i < sampleByFillSize; i++) {
                if (!isNoneKeyword(sampleByFill.getQuick(i).token)) {
                    isFillNone = false;
                    break;
                }
            }
            if (sampleBy != null && nested.hasGroupingSets() && !isFillNone) {
                rejectDuplicateGroupingSets(model, nested, sampleByFill.getQuick(0).position);
            }

            if (sampleBy != null && nested.getGroupByPosition() > 0) {
                // The error points at the first key when the key follows GROUP BY in the same text,
                // and at GROUP BY otherwise. The variables a client declares outside the text read
                // as a DECLARE block ahead of it, though their positions lie past it, see
                // SqlParser.isInQueryVariables(). So a key that one of them supplies to the
                // statement points at GROUP BY, and one that follows GROUP BY in a sub-query a
                // variable holds points at the key.
                final int groupByPosition = nested.getGroupByPosition();
                final int keyPosition = nested.getGroupBy().size() > 0 ? nested.getGroupBy().getQuick(0).position : -1;
                final boolean isKeyInVariables = SqlParser.isInQueryVariables(keyPosition);
                final boolean isGroupByInVariables = SqlParser.isInQueryVariables(groupByPosition);
                final int errorPosition = keyPosition > groupByPosition && isKeyInVariables == isGroupByInVariables
                        ? keyPosition
                        : groupByPosition;
                throw SqlException.$(errorPosition, "SELECT query must not contain both GROUP BY and SAMPLE BY");
            }

            if (sampleBy != null && isWindowJoin(nested)) {
                throw SqlException.$(sampleBy.position, "SAMPLE BY cannot be used with WINDOW JOIN");
            }

            if (sampleBy != null && isHorizonJoin(nested)) {
                throw SqlException.$(sampleBy.position, "SAMPLE BY cannot be used with HORIZON JOIN");
            }

            if (sampleBy != null && nested.hasGroupingSets() && timestamp == null && nested.getTableName() == null && nested.getNestedModel() != null) {
                timestamp = inferGroupingSetsSampleByTimestamp(nested);
            }
            // Only this rewrite runs SAMPLE BY with grouping sets, and it needs the designated
            // timestamp. Without the check, the projection check fails later with an unrelated error.
            if (sampleBy != null && nested.hasGroupingSets() && timestamp == null) {
                final ExpressionNode tableNameExpr = nested.getTableNameExpr();
                throw SqlException.$(
                        tableNameExpr != null ? tableNameExpr.position : nested.getModelPosition(),
                        "base query does not provide designated TIMESTAMP column"
                );
            }

            // Day-or-larger stride + non-UTC TIME ZONE: DST makes UTC bucket widths
            // vary (e.g. Berlin "1d" spans 23h on spring-forward, 25h on fall-back),
            // so the fill sampler must walk local-calendar boundaries to match
            // timestamp_floor_utc. setFillTimezoneName below tells generateFill to
            // wrap the UTC sampler in TimezoneFloorTimestampSampler.
            final boolean isSampleBySuperDay = sampleBy != null
                    && !sampleBy.token.isEmpty()
                    && !CommonUtils.isSubDayUnit(sampleBy.token.charAt(sampleBy.token.length() - 1));
            boolean hasFillFastPathTz = false;
            if (sampleByTimezoneName != null && isSampleBySuperDay) {
                for (int i = 0, n = sampleByFill.size(); i < n; i++) {
                    if (!isNoneKeyword(sampleByFill.getQuick(i).token)) {
                        hasFillFastPathTz = true;
                        break;
                    }
                }
            }

            if (
                    sampleBy != null
                            && timestamp != null
                            // null offset means ALIGN TO FIRST OBSERVATION, and we only support ALIGN TO CALENDAR
                            && sampleByOffset != null
                            // LINEAR normally stays on the dedicated SAMPLE BY path. GROUPING SETS
                            // always need the GROUP BY rewrite so generateFill can reject unsupported
                            // FILL(PREV/LINEAR) modes with the grouping-sets-specific diagnostic.
                            && (nested.hasGroupingSets() || !hasLinearFill(sampleByFill))
                            && sampleByUnit == null
                            && (sampleByFrom == null || ((sampleByFrom.type != BIND_VARIABLE) && (sampleByFrom.type != FUNCTION) && (sampleByFrom.type != OPERATION)))
            ) {
                // Validate that the model does not have wildcard column names.
                // Using wildcard in group-by expression makes SQL ambiguous and
                // error-prone. For example, additive table metadata changes (adding a column)
                // will change the outcome of existing queries, if those supported wildcards for
                // as group-by keys.
                final ObjList<ExpressionNode> maybeKeyed = new ObjList<>();
                for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                    final QueryColumn column = model.getColumns().getQuick(i);
                    final ExpressionNode ast = column.getAst();
                    if (ast.isWildcard()) {
                        throw SqlException.$(column.getAst().position, "wildcard column select is not allowed in sample-by queries");
                    }

                    if (ast.type == LITERAL || ast.type == FUNCTION || ast.type == OPERATION) {
                        maybeKeyed.add(ast);
                    }
                }

                if (hasNoAggregateQueryColumns(model)) {
                    throw SqlException.$(nested.getSampleBy().position, "at least one aggregation function must be present in 'select' clause");
                }

                validateConstOrRuntimeConstFunction(sampleByTimezoneName, sqlExecutionContext);

                // When timestamp is not explicitly selected, we will
                // need to add it artificially to enable group-by to
                // have access to bucket key. If this happens, the artificial
                // timestamp is added as the last column and this flag is set.
                // SAMPLE_BY_REWRITE_WRAP_REMOVE_TIMESTAMP

                // Another reason for creating the wrapper is to re-introduce the copies of the
                // timestamp column. These are actively removed from the group-by model, to make sure they
                // don't pollute the group-by keys.

                int wrapAction = SAMPLE_BY_REWRITE_NO_WRAP;

                // this may or may not be our guy, but may not be, depending on fill settings

                // plan of action:
                // 1. analyze sample by expression and replace expression in the same position where timestamp
                //    is in the select clause (timestamp may not be selected, we have to have a wrapper)
                // 2. clear the sample by clause
                // 3. wrap the result into an order by to maintain the timestamp order, but this can be optional

                // the timestamp could be selected but also aliased
                CharSequence timestampColumn = timestamp.token;
                CharSequence timestampAlias = null;
                for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                    final QueryColumn qc = model.getBottomUpColumns().getQuick(i);
                    if (qc.getAst().type == LITERAL && Chars.equalsIgnoreCase(qc.getAst().token, timestampColumn)) {
                        timestampAlias = qc.getAlias();
                    }
                }

                if (timestampAlias == null) {
                    // Let's not give up yet, the timestamp column might be prefixed
                    // with either table name or table alias
                    if (nested.getAlias() != null) {
                        // table is indeed aliased
                        CharacterStoreEntry e = characterStore.newEntry();
                        e.put(nested.getAlias().token).putAscii('.').put(timestamp.token);
                        CharSequence tableAliasPrefixedTimestampColumn = e.toImmutable();
                        timestampAlias = model.getColumnNameToAliasMap().get(tableAliasPrefixedTimestampColumn);
                        if (timestampAlias != null) {
                            timestampColumn = tableAliasPrefixedTimestampColumn;
                        }
                    }

                    // still nothing? Let's try table prefix very last time.
                    if (timestampAlias == null && nested.getTableName() != null) {
                        CharacterStoreEntry e = characterStore.newEntry();
                        e.put(nested.getTableName()).putAscii('.').put(timestamp.token);
                        CharSequence tableNamePrefixedTimestampColumn = e.toImmutable();
                        timestampAlias = model.getColumnNameToAliasMap().get(tableNamePrefixedTimestampColumn);
                        if (timestampAlias != null) {
                            timestampColumn = tableNamePrefixedTimestampColumn;
                        }
                    }
                }

                if (timestampAlias == null && nested.getJoinModels().size() > 1 && isAmbiguousJoinColumn(nested, timestampColumn)) {
                    // We're dealing with a join, let's check if the timestamp needs a prefix.
                    final CharSequence tableAlias = nested.getAlias() != null ? nested.getAlias().token : nested.getTableName();
                    final CharacterStoreEntry e = characterStore.newEntry();
                    e.put(tableAlias).putAscii('.').put(timestamp.token);
                    timestampColumn = e.toImmutable();
                }

                if (maybeKeyed.size() > 0
                        && !nested.hasGroupingSets()
                        && nested.getTableName() == null
                        && ((sampleByFrom != null || sampleByTo != null) || (sampleByFillSize > 0 && !isNoneKeyword(sampleByFill.getQuick(0).token)))) {
                    // Down-sampling of sub-queries yields a null table name; the nested
                    // rewrite happens through replaceAndTransferDependents and the outer
                    // SAMPLE BY code path is not applicable here.
                    return replaceAndTransferDependents(originalSbModel, model);
                }

                // These lists collect timestamp copies that we remove from the group-by model.
                // The goal is to re-populate the wrapper model with the copies in the correct positions.
                tempColumns.clear();
                tempIntList.clear();
                int needRemoveColumns = 0;
                boolean timestampOnly = true;

                // Check if there are aliased timestamp-only references, e.g.
                // `select timestamp a, timestamp b, timestamp c`
                // or it's an expression with timestamp references and aggregate functions, e.g.
                // `select timestamp, count() / timestamp::long`
                // We will remove copies from this model and add them back in the wrapper.
                // The aggregate functions need to be added to the model and referenced in the wrapper.

                // columnToAlias map is lossy, it only stores "last" alias (non-deterministic)
                // to find other aliases we have to loop thru all the columns. We are removing
                // columns in this loop, that is why there is no auto-increment.
                for (int i = 0, k = 0, n = model.getBottomUpColumns().size(); i < n; k++) {
                    final QueryColumn qc = model.getBottomUpColumns().getQuick(i);
                    final boolean isFunctionWithTsColumn = (qc.getAst().type == FUNCTION || qc.getAst().type == OPERATION)
                            && nonAggregateFunctionDependsOn(qc.getAst(), nested.getTimestamp());
                    if (
                            isFunctionWithTsColumn ||
                                    // also check all literals that refer timestamp column, except the one
                                    // with our chosen timestamp alias
                                    (timestampAlias != null && qc.getAst().type == LITERAL
                                            && Chars.equalsIgnoreCase(qc.getAst().token, timestampColumn)
                                            && !Chars.equalsIgnoreCase(qc.getAlias(), timestampAlias))
                    ) {
                        model.removeColumn(i);
                        n--;

                        if (checkForChildAggregates(qc.getAst())) {
                            // Replace aggregate functions with aliases and add the functions to the group by model.
                            // E.g. `select ts, count() / ts::long` -> `select ts, count / ts::long from (select count(), ...`
                            // If other key columns are also present in the expression, they'll be dealt with later,
                            // when we collect tempCharSequenceHashSet.
                            needRemoveColumns += rewriteTimestampMixedWithAggregates(qc.getAst(), model);
                        }

                        // Collect indexes of the removed columns, as they appear in the original list.
                        // This is a "deleting" loop, the "i" is not representative of the original column
                        // positions, which is why we need another index "k".
                        tempIntList.add(k);
                        tempColumns.add(qc);
                        wrapAction |= SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES;
                        if (isFunctionWithTsColumn) {
                            timestampOnly = false;
                        }
                    } else {
                        if (!Chars.equalsIgnoreCase(qc.getAst().token, timestampColumn)) {
                            timestampOnly = false;
                        }
                        i++;
                    }
                }

                // the "select" clause does not include timestamp
                if (timestampAlias == null) {
                    wrapAction |= SAMPLE_BY_REWRITE_WRAP_REMOVE_TIMESTAMP;

                    // Add artificial timestamp column at the end of the
                    // selected column list. While doing that we also
                    // need to avoid alias conflicts.

                    timestampAlias = createColumnAlias(timestampColumn, model);
                    model.addBottomUpColumnIfNotExists(nextColumn(timestampAlias, true, timestamp.position));

                    timestampOnly = false;
                    needRemoveColumns++;
                }

                if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES) != 0) {
                    // column alias indexes have shifted because of the removal of duplicate timestamp columns
                    model.updateColumnAliasIndexes();
                }

                final int timestampPos = model.getColumnAliasIndex(timestampAlias);
                if (timestampPos == -1) {
                    throw SqlException.$(timestamp.position, "unexpected timestamp expression");
                }

                final ExpressionNode tsFloorFunc = expressionNodePool.next();
                tsFloorFunc.token = TimestampFloorFromOffsetUtcFunctionFactory.NAME;
                tsFloorFunc.type = FUNCTION;
                tsFloorFunc.paramCount = 5;
                tsFloorFunc.position = sampleBy.position;

                CharacterStoreEntry characterStoreEntry = characterStore.newEntry();
                characterStoreEntry.put('\'').put(sampleBy.token).put('\'');

                final ExpressionNode tsFloorIntervalParam = expressionNodePool.next();
                tsFloorIntervalParam.token = characterStoreEntry.toImmutable();
                tsFloorIntervalParam.paramCount = 0;
                tsFloorIntervalParam.type = CONSTANT;
                tsFloorIntervalParam.position = sampleBy.position;

                final ExpressionNode tsFloorTsParam = expressionNodePool.next();
                tsFloorTsParam.token = timestampColumn;
                tsFloorTsParam.position = model.getBottomUpColumns().getQuick(timestampPos).getAst().position;
                tsFloorTsParam.paramCount = 0;
                tsFloorTsParam.type = LITERAL;

                boolean isSubDay = !sampleBy.token.isEmpty() && CommonUtils.isSubDayUnit(sampleBy.token.charAt(sampleBy.token.length() - 1));

                // Pass the timezone to timestamp_floor_utc so it can anchor buckets at local
                // hour boundaries (important for non-hour-aligned timezones like Asia/Kolkata
                // or Asia/Kathmandu). However, when both a sub-day interval and FROM are present,
                // the timezone is redundant: to_utc(FROM, tz) already converts the user's local
                // anchor to UTC, and sub-day bucketing from that anchor is purely uniform intervals
                // in UTC space. Passing the timezone again would double-apply the offset.
                if (sampleByTimezoneName != null && !(isSubDay && sampleByFrom != null)) {
                    tsFloorFunc.args.add(sampleByTimezoneName);
                } else {
                    final ExpressionNode nullTimezone = expressionNodePool.next();
                    nullTimezone.type = CONSTANT;
                    nullTimezone.token = "null";
                    nullTimezone.precedence = 0;
                    tsFloorFunc.args.add(nullTimezone);
                }
                tsFloorFunc.args.add(sampleByOffset);
                // If SAMPLE BY FROM ... is present, we need to include it in the timestamp_floor() call.
                // This value is populated from the FROM clause and anchors the calendar-aligned buckets
                // to an offset other than the unix epoch.
                if (sampleByFrom != null) {
                    if (isSubDay && sampleByTimezoneName != null) {
                        tsFloorFunc.args.add(createToUtcCall(sampleByFrom, sampleByTimezoneName));
                    } else {
                        tsFloorFunc.args.add(sampleByFrom);
                    }
                } else {
                    final ExpressionNode nullExpr = expressionNodePool.next();
                    nullExpr.type = CONSTANT;
                    nullExpr.token = "null";
                    nullExpr.precedence = 0;
                    tsFloorFunc.args.add(nullExpr);
                }
                tsFloorFunc.args.add(tsFloorTsParam);
                tsFloorFunc.args.add(tsFloorIntervalParam);

                model.getBottomUpColumns().setQuick(
                        timestampPos,
                        queryColumnPool.next().of(timestampAlias, tsFloorFunc)
                );

                // The node that becomes the bucket column of the group-by model.
                ExpressionNode fillBucketKey = tsFloorFunc;
                if (timestampOnly || nested.getGroupBy().size() > 0 || nested.hasGroupingSets()) {
                    // The GROUP BY gets its own copy, as an explicit GROUP BY gets a clone of the
                    // projection it names. Over a join, rewriteSelectClause0 qualifies and
                    // translates the GROUP BY keys in place, so a node shared with the projection
                    // would be rewritten twice and lose the column it reads. The group-by model
                    // then carries the copy as its bucket column.
                    fillBucketKey = ExpressionNode.deepClone(expressionNodePool, tsFloorFunc);
                    nested.addGroupBy(fillBucketKey);
                }

                // For SAMPLE BY with GROUPING SETS, add the timestamp column index
                // to every grouping set. The timestamp is always an active key -
                // it is never rolled up, since each time bucket must be preserved.
                if (nested.hasGroupingSets()) {
                    int tsGroupByIndex = nested.getGroupBy().size() - 1;
                    ObjList<IntList> sets = nested.getGroupingSets();
                    for (int s = 0, n = sets.size(); s < n; s++) {
                        sets.getQuick(s).add(tsGroupByIndex);
                    }
                }

                // Sub-day SAMPLE BY with a TIME ZONE: tsFloor's FROM argument is
                // shifted via to_utc(FROM, tz) above, so wrap fillFrom/fillTo with
                // the same call to keep the fill grid aligned.
                final boolean hasSubDayTimezoneWrap = isSubDay && sampleByTimezoneName != null;
                nested.setFillFrom(hasSubDayTimezoneWrap && sampleByFrom != null
                        ? createToUtcCall(sampleByFrom, sampleByTimezoneName) : sampleByFrom);
                nested.setFillTo(hasSubDayTimezoneWrap && sampleByTo != null
                        ? createToUtcCall(sampleByTo, sampleByTimezoneName) : sampleByTo);
                nested.setFillStride(sampleBy);
                // SqlCodeGenerator.generateFill locates the bucket key by this node's identity
                // instead of guessing from column names: a user column such as first(ts) AS ts
                // carries the timestamp's name but is not the bucket, and rewriteSelectClause0
                // may rename the bucket's alias when an aggregate claims it first (#7838).
                nested.setFillBucketKey(fillBucketKey);
                nested.setFillTimezoneName(hasFillFastPathTz ? sampleByTimezoneName : null);
                nested.setFillValues(sampleByFill);
                // Propagate offset to the fill cursor only when the sampler grid
                // can match timestamp_floor_utc's effectiveOffset = (fromTs + offset)
                // mod bucket: no timezone, sub-day + timezone + FROM (covered by the
                // to_utc wrap above), or day-or-larger + timezone + FILL (covered by
                // TimezoneFloorTimestampSampler). Other timezone cases anchor on the
                // already-floored firstTs and must not re-apply the offset.
                // ZERO_OFFSET is the parser's '00:00' singleton; the code generator
                // already defaults calendarOffset to 0 when fillOffset is null.
                if (shouldPropagateFillOffset(
                        sampleByTimezoneName,
                        hasSubDayTimezoneWrap,
                        sampleByFrom,
                        hasFillFastPathTz,
                        sampleByOffset
                )) {
                    nested.setFillOffset(sampleByOffset);
                }

                // clear sample by (but keep FILL and FROM-TO)
                nested.setSampleBy(null);
                nested.setSampleByOffset(null);
                nested.setSampleByFromTo(null, null);

                if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES) != 0) {
                    tempCharSequenceHashSet.clear();
                    for (int i = 0, n = tempColumns.size(); i < n; i++) {
                        fixTimestampAndCollectMissingTokens(tempColumns.get(i).getAst(), timestampColumn, timestampAlias, tempCharSequenceHashSet);
                    }
                    for (int i = 0, size = tempCharSequenceHashSet.size(); i < size; i++) {
                        final CharSequence dependentToken = tempCharSequenceHashSet.get(i);
                        if (model.getAliasToColumnMap().excludes(dependentToken)) {
                            model.addBottomUpColumn(nextColumn(dependentToken));
                            needRemoveColumns++;
                        }
                    }
                }

                // Normalize ORDER BY by replacing column names with their aliases.
                // That's because we may have to move explicit ORDER BY to an upper level, e.g. after to_utc() conversion.
                if (nested.getOrderBy().size() > 0) {
                    final ObjList<ExpressionNode> orderBy = nested.getOrderBy();
                    for (int i = 0, n = orderBy.size(); i < n; i++) {
                        replaceColumnsWithAliases(orderBy.getQuick(i), model);
                    }
                }

                IQueryModel orderByModel = nested;

                if (nested.getOrderBy().size() == 0) {
                    // There is no explicit ORDER BY, so we need to add one.
                    final ExpressionNode orderBy = expressionNodePool.next();
                    orderBy.token = timestampAlias;
                    orderBy.type = LITERAL;
                    orderByModel.getOrderBy().add(orderBy);
                    orderByModel.getOrderByDirection().add(0);
                    orderByModel.setTimestamp(nextLiteral(timestamp.token));
                }

                if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES) != 0 && needRemoveColumns > 0) {
                    model = wrapWithSelectModel(model, model.getBottomUpColumns().size() - needRemoveColumns);
                    addColumnToSelectModel(model, tempIntList, tempColumns, timestampAlias);
                    orderByModel = model.getNestedModel();
                } else if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES) != 0) {
                    model = wrapWithSelectModel(model, tempIntList, tempColumns, timestampAlias);
                    orderByModel = model.getNestedModel();
                } else if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_REMOVE_TIMESTAMP) != 0) {
                    // We added artificial timestamp, which has to be removed
                    // in the outer query. Single query consists of two
                    // nested QueryModel instances. The outer of the two is
                    // SELECT model and the inner of the two is the model providing
                    // all available columns.

                    // copy columns from the "sample by" SELECT model
                    model = wrapWithSelectModel(model, model.getBottomUpColumns().size() - 1);
                    orderByModel = model.getNestedModel();
                }

                // If we removed functions with timestamp column as an argument, they could be
                // used in the ORDER BY clause, so we need to move it at the level where
                // the functions are restored.
                if ((wrapAction & SAMPLE_BY_REWRITE_WRAP_ADD_TIMESTAMP_COPIES) != 0 && nested.getOrderBy().size() > 0) {
                    final ObjList<ExpressionNode> orderBy = nested.getOrderBy();
                    final IntList orderByDirection = nested.getOrderByDirection();
                    for (int i = 0, n = orderBy.size(); i < n; i++) {
                        orderByModel.addOrderBy(orderBy.getQuick(i), orderByDirection.getQuick(i));
                    }
                    nested.clearOrderBy();
                    // LIMIT must apply to the sorted rows, so move it to the wrapper along with ORDER BY.
                    // Left on the original model, it would cut the rows in hash order, before the sort (#7746).
                    if (originalSbModel.getLimitLo() != null || originalSbModel.getLimitHi() != null) {
                        model.setLimitPosition(originalSbModel.getLimitPosition());
                        model.moveLimitFrom(originalSbModel);
                    }
                }
            }

            // recurse nested models
            IQueryModel oldSbNested2 = nested.getNestedModel();
            nested.setNestedModel(rewriteSampleBy(oldSbNested2, sqlExecutionContext));

            // join models
            for (int i = 1, n = nested.getJoinModels().size(); i < n; i++) {
                IQueryModel joinModel = nested.getJoinModels().getQuick(i);
                IQueryModel oldSbJmNested2 = joinModel.getNestedModel();
                joinModel.setNestedModel(rewriteSampleBy(oldSbJmNested2, sqlExecutionContext));
            }
        }

        // unions
        IQueryModel oldSbUnion2 = model.getUnionModel();
        model.setUnionModel(rewriteSampleBy(oldSbUnion2, sqlExecutionContext));
        return replaceAndTransferDependents(originalSbModel, model);
    }

    /**
     * Desugars every valid {@code SUBSAMPLE} method into a windowed keep-flag subquery, for example:
     * <pre>
     *   SELECT &lt;cols&gt; FROM t SUBSAMPLE uniform(N)
     *   =&gt;
     *   SELECT &lt;cols&gt;
     *   FROM (SELECT &lt;cols&gt;, uniform(N) OVER (ORDER BY ts) __keep_subsample FROM t)
     *   WHERE __keep_subsample
     * </pre>
     * The dispatch below is total: valid count/value methods migrate (including bind variables,
     * aggregation wrappers, and joins), while invalid shapes throw cursor-compatible errors here.
     * No count/value SUBSAMPLE node is left for the legacy code-generation path.
     */
    private IQueryModel rewriteSubsample(IQueryModel model, @Transient SqlExecutionContext sqlExecutionContext) throws SqlException {
        return rewriteSubsample(model, sqlExecutionContext, false);
    }

    private void verifyNoResidualSubsample(IQueryModel model, boolean hasRewrittenSelect) throws SqlException {
        if (model == null) {
            return;
        }
        // QueryModelWrapper delegates to its shared model even when it is not optimisable.
        if (model.getSubsample() != null) {
            throw SqlException.$(model.getSubsamplePosition(), "internal error: unhandled SUBSAMPLE rewrite");
        }
        if (hasRewrittenSelect) {
            final ObjList<QueryColumn> columns = model.getColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                if (columns.getQuick(i) instanceof WindowExpression window && window.isSubsampleProjectionPending()) {
                    throw SqlException.$(window.getSubsamplePosition(), "internal error: unbound SUBSAMPLE projection");
                }
            }
        }
        if (!model.isOptimisable()) {
            return;
        }
        verifyNoResidualSubsample(model.getNestedModel(), hasRewrittenSelect);
        final ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            verifyNoResidualSubsample(joinModels.getQuick(i), hasRewrittenSelect);
        }
        verifyNoResidualSubsample(model.getUnionModel(), hasRewrittenSelect);
    }

    /**
     * @param insideJoin true when this {@code model} is already known to sit inside a join - either
     *                   because an ancestor call found {@code nested} to be a multi-branch join
     *                   (this level or an outer one), or because this call was reached through the
     *                   per-branch recursion below. Propagated downward through every recursive call
     *                   (nested model, join branches, union model) so a SUBSAMPLE arbitrarily deep
     *                   inside any join branch - not just one directly attached to the join node
     *                   itself - is still flagged. Only sdt refuses a join context (it throws); the
     *                   count/value methods migrate above the completed join projection.
     */
    private IQueryModel rewriteSubsample(IQueryModel model, @Transient SqlExecutionContext sqlExecutionContext, boolean insideJoin) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return model;
        }
        final IQueryModel originalModel = model;

        final IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            // A directly-attached SUBSAMPLE is in a join context either because an ancestor already
            // flagged it, or because `nested` (the FROM target at this level) is itself a multi-branch
            // join - e.g. `... FROM a ASOF JOIN b SUBSAMPLE lttb(...)`, where the subsample sits on the
            // join node itself.
            final boolean subsampleInJoinContext = insideJoin || nested.getJoinModels().size() > 1;
            // Desugar inner SUBSAMPLE first so nested subqueries are rewritten before this level.
            nested.setNestedModel(rewriteSubsample(nested.getNestedModel(), sqlExecutionContext, subsampleInJoinContext));
            for (int i = 1, n = nested.getJoinModels().size(); i < n; i++) {
                final IQueryModel joinModel = nested.getJoinModels().getQuick(i);
                // Every non-primary join branch is, by construction, inside a join - regardless of
                // whether this branch is a plain table or a parenthesized subquery carrying its own
                // SUBSAMPLE (e.g. `a ASOF JOIN (SELECT ... FROM b SUBSAMPLE lttb(...)) b`).
                joinModel.setNestedModel(rewriteSubsample(joinModel.getNestedModel(), sqlExecutionContext, true));
            }

            final ExpressionNode subsample = nested.getSubsample();
            if (subsample != null) {
                final int subsamplePos = nested.getSubsamplePosition();
                // SUBSAMPLE consumes the completed SELECT projection, just as the removed cursor consumed
                // the factory produced for that projection. Resolve the designated timestamp through every
                // projection alias and reject it when the projection hides it; never reach through the
                // boundary and bind an inner table's raw timestamp token.
                final CharSequence windowTsToken = findVisibleSubsampleTimestamp(model);
                final ExpressionNode sourceTimestamp = findSubsampleSourceTimestamp(nested);
                final ExpressionNode timestamp = windowTsToken != null
                        ? nextLiteral(windowTsToken, sourceTimestamp != null ? sourceTimestamp.position : subsamplePos)
                        : null;
                // TOTAL count/value + sdt gates. Every SUBSAMPLE shape either MIGRATES to a keep-flag
                // window function or THROWS a cursor-compatible SqlException here. Structural rejects
                // (wrong arity, non-literal value, target/stride/seed that is neither a constant nor a
                // bind variable, an invalid
                // CONSTANT target/stride/seed, unknown method) throw at rewrite with the cursor's exact
                // message and position. Range/type errors for a bind-variable target/stride MIGRATE and
                // are re-reported cursor-identically by the window factory at runtime; LTTB's raw gap
                // token is validated here so constant expressions do not widen the old grammar.
                // Aggregation contexts (SAMPLE BY / GROUP BY) and join contexts migrate through the
                // completed projection wrapper; only sdt still refuses those.
                if (Chars.equalsIgnoreCase(subsample.token, "uniform")) {
                    if (subsample.paramCount != 1) {
                        throw SqlException.$(subsample.position, "uniform() requires exactly 1 argument: target points");
                    }
                    if (timestamp == null) {
                        throw subsampleTimestampMissing(subsamplePos, sourceTimestamp != null);
                    }
                    validatePositionTargetOrThrow(subsample.args.getQuick(0), false, sqlExecutionContext);
                    model = desugarUniformSubsample(model, nested, subsample, timestamp, windowTsToken);
                } else if (Chars.equalsIgnoreCase(subsample.token, "cadence")) {
                    if (subsample.paramCount < 1 || subsample.paramCount > 2) {
                        throw SqlException.$(subsample.position, "cadence() requires 1 or 2 arguments: stride and optional seed");
                    }
                    if (timestamp == null) {
                        throw subsampleTimestampMissing(subsamplePos, sourceTimestamp != null);
                    }
                    validatePositionTargetOrThrow(subsample.args.getQuick(0), true, sqlExecutionContext);
                    if (subsample.paramCount == 2) {
                        validateCadenceSeedOrThrow(subsample.args.getQuick(1), sqlExecutionContext);
                    }
                    model = desugarCadenceSubsample(model, nested, subsample, timestamp, windowTsToken);
                } else if (Chars.equalsIgnoreCase(subsample.token, "m4")
                        || Chars.equalsIgnoreCase(subsample.token, "minmax")) {
                    if (subsample.paramCount < 2) {
                        throw SqlException.$(subsample.position, subsample.token)
                                .put("() requires at least 2 arguments: column and target points");
                    }
                    if (subsample.paramCount > 2) {
                        throw SqlException.$(subsample.args.getQuick(2).position, subsample.token)
                                .put("() accepts exactly 2 arguments: column and target points");
                    }
                    model = desugarPendingSubsample(model, nested, subsample, timestamp, windowTsToken, sourceTimestamp != null);
                } else if (Chars.equalsIgnoreCase(subsample.token, "lttb")) {
                    if (subsample.paramCount < 2) {
                        throw SqlException.$(subsample.position, "lttb() requires at least 2 arguments: column and target points");
                    }
                    if (subsample.paramCount > 3) {
                        throw SqlException.$(subsample.args.getQuick(3).position, "lttb() accepts at most 3 arguments: column, target points, and optional gap threshold");
                    }
                    model = desugarPendingSubsample(model, nested, subsample, timestamp, windowTsToken, sourceTimestamp != null);
                } else if (Chars.equalsIgnoreCase(subsample.token, "sdt")) {
                    // TOTAL GATE for sdt. Unlike the other methods, sdt has NO custom SUBSAMPLE cursor,
                    // so a non-migrable sdt node must NOT fall through to codegen (which would only emit
                    // the misleading "unknown subsample method: sdt"). Every sdt shape therefore either
                    // MIGRATES to the sdt(ts, value, compdev) keep-flag window function, or throws a
                    // specific SqlException here. Clause-level errors (join, arity, aggregation
                    // context, missing designated timestamp) point at the sdt token; argument errors
                    // point at the offending argument node.
                    //
                    // Migrate when: not in a join context; a designated timestamp is present; exactly 2
                    // arguments (value, compdev); not an aggregation context; the value arg (arg 0) is a
                    // bare column literal (same by-name reasoning as m4/minmax/lttb); and compdev (arg 1)
                    // is a compile-time, non-negative, finite double constant (isConstantSdtCompdev).
                    // A value literal naming a non-numeric (SYMBOL/VARCHAR) column still migrates - its
                    // existence/type is unknown at rewrite time - and the sdt window factory rejects it at
                    // runtime with its own numeric-type overload message.
                    if (subsampleInJoinContext) {
                        throw SqlException.$(subsample.position, "SUBSAMPLE sdt is not supported inside a join");
                    }
                    if (subsample.paramCount != 2) {
                        throw SqlException.$(subsample.position, "sdt() requires exactly 2 arguments: column and compdev");
                    }
                    if (isAggregationContext(model, nested)) {
                        throw SqlException.$(subsample.position, "SUBSAMPLE sdt is not supported in an aggregation context");
                    }
                    model = desugarPendingSubsample(model, nested, subsample, timestamp, windowTsToken, sourceTimestamp != null);
                } else {
                    // Total catch-all: an unrecognised method name. Report it before any timestamp check,
                    // because no timestamp fix can make the query valid.
                    throw SqlException.$(subsample.position, "unknown subsample method: ").put(subsample.token)
                            .put(". Supported methods: lttb, m4, minmax, uniform, cadence, sdt");
                }
            }
        }

        // unions
        model.setUnionModel(rewriteSubsample(model.getUnionModel(), sqlExecutionContext, insideJoin));
        return replaceAndTransferDependents(originalModel, model);
    }

    /**
     * TOTAL validation for a position-only SUBSAMPLE target/stride (uniform/cadence), preserving the
     * legacy validation contract:
     * <ul>
     *   <li>a valid CONSTANT (using the legacy target/stride range contract) migrates;</li>
     *   <li>a bind-variable / runtime constant migrates - the window factory re-validates its range and
     *       type per execution, cursor-identically;</li>
     *   <li>an INVALID constant (NULL, out of range, non-integer type) throws the cursor-identical
     *       {@code SqlException} at {@code node.position}; and</li>
     *   <li>anything that is neither a constant nor a bind variable throws "{@code <param>} must be a
     *       constant or bind variable" at {@code node.position}.</li>
     * </ul>
     * {@code cadence} selects the stride wording (else the target-point-count wording).
     */
    private void validatePositionTargetOrThrow(ExpressionNode node, boolean isCadence, SqlExecutionContext sqlExecutionContext) throws SqlException {
        SubsampleValidator.validatePositionTargetOrThrow(node, isCadence, functionParser, sqlExecutionContext);
    }

    /**
     * TOTAL validation for a cadence seed (arg 1). Mirrors the legacy cursor: a literal NULL (random
     * mode), a non-NULL integer constant (deterministic), and a bind-variable / runtime-constant seed all
     * MIGRATE - the cadence window factory reproduces the runtime "seed must be set" error for an unset
     * bind variable. A non-integer constant seed throws "integer or NULL expected for seed", and a seed
     * that is neither a constant nor a bind variable throws "seed must be a constant, bind variable, or
     * NULL" - both cursor-identical at {@code node.position}.
     */
    private void validateCadenceSeedOrThrow(ExpressionNode node, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (node.type == ExpressionNode.LITERAL) {
            // a column reference is never a constant; FunctionParser would otherwise report it as an unknown column
            throw SqlException.$(node.position, "seed must be a constant, bind variable, or NULL");
        }
        Function func = null;
        try {
            func = functionParser.parseFunction(node, EmptyRecordMetadata.INSTANCE, sqlExecutionContext);
            if (ColumnType.isNull(func.getType())) {
                return; // literal NULL -> random mode; migrates
            }
            final boolean constant = func.isConstant();
            if (!constant && !func.isRuntimeConstant()) {
                throw SqlException.$(node.position, "seed must be a constant, bind variable, or NULL");
            }
            if (constant) {
                final int tag = ColumnType.tagOf(func.getType());
                if (tag != ColumnType.INT && tag != ColumnType.LONG && tag != ColumnType.SHORT && tag != ColumnType.BYTE) {
                    throw SqlException.$(node.position, "integer or NULL expected for seed");
                }
            }
            // A constant integer or a bind-variable / runtime-constant seed migrates.
        } finally {
            Misc.free(func);
        }
    }

    /**
     * Resolves a value-inspecting SUBSAMPLE argument against the completed SELECT projection. The
     * returned alias and type are authoritative for both validation and execution; an underlying table
     * column with the same name must never shadow a projected cast/expression.
     */
    private QueryColumn resolveVisibleSubsampleColumnOrThrow(IQueryModel model, ExpressionNode valueNode) throws SqlException {
        if (valueNode.type != ExpressionNode.LITERAL) {
            if (valueNode.type == ExpressionNode.CONSTANT) {
                throw SqlException.$(valueNode.position, "SUBSAMPLE value argument must be a column name, not a constant");
            }
            if (valueNode.type == ExpressionNode.BIND_VARIABLE) {
                throw SqlException.$(valueNode.position, "SUBSAMPLE value argument must be a column name, not a bind variable");
            }
            throw SqlException.$(
                    valueNode.position,
                    "SUBSAMPLE value argument must be a column name; alias the expression in the SELECT list and reference the alias"
            );
        }

        // The child SELECT rewrite has completed this boundary, including wildcard joins and aliases.
        // Never consult source-token maps or descend through a renamed output.
        QueryColumn valueColumn = model.getAliasToColumnMap().get(valueNode.token);
        if (valueColumn == null) {
            // ExpressionParser strips literal quotes; completed aliases retain protective quotes.
            valueColumn = model.getAliasToColumnMap().get(SqlUtil.protectColumnAlias(characterStore, valueNode.token));
        }
        if (valueColumn != null && !valueColumn.isGenerated()) {
            return valueColumn;
        }
        if (Chars.indexOfLastUnquoted(valueNode.token, '.') > -1) {
            throw SqlException.$(
                    valueNode.position,
                    "qualified column names are not supported in SUBSAMPLE arguments; use the unqualified SELECT list name"
            );
        }
        throw SqlException.$(valueNode.position, "column not found in SELECT list: ").put(valueNode.token);
    }

    /**
     * Distinguishes a query source without a designated timestamp from a projection that hides one, so the
     * message tells the user which of the two to fix.
     */
    private static SqlException subsampleTimestampMissing(int position, boolean isTimestampHidden) {
        final SqlException e = SqlException.$(position, "SUBSAMPLE requires a designated timestamp column; ");
        return isTimestampHidden
                ? e.put("the SELECT list must include it unchanged")
                : e.put("the query source has no designated timestamp");
    }

    private static ExpressionNode findSubsampleSourceTimestamp(IQueryModel model) {
        IQueryModel current = model;
        while (current != null) {
            if (current.getTimestamp() != null) {
                return current.getTimestamp();
            }
            current = current.getNestedModel();
        }
        return null;
    }

    private static boolean hasUnresolvableSdtCompdevReference(ExpressionNode compdevNode, SqlExecutionContext sqlExecutionContext) {
        // An independently invalid outer reference preserves SDT's shape error even when
        // parsing encounters another error first. Inspect only the error path: successful
        // constant folding can discard binds. Query models have their own metadata scope.
        final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
        final ObjList<ExpressionNode> nodes = new ObjList<>();
        nodes.add(compdevNode);
        while (nodes.size() > 0) {
            final ExpressionNode node = nodes.popLast();
            if (node == null || node.type == ExpressionNode.QUERY) {
                continue;
            }
            switch (node.paramCount) {
                case 0 -> {
                    if (node.type == ExpressionNode.LITERAL) {
                        return true;
                    }
                    if (node.type == ExpressionNode.BIND_VARIABLE) {
                        if (node.token.charAt(0) == ':') {
                            if (bindVariableService != null && bindVariableService.getFunction(node.token) == null) {
                                return true;
                            }
                        } else {
                            try {
                                if (Numbers.parseInt(node.token, 1, node.token.length()) < 1) {
                                    return true;
                                }
                            } catch (NumericException e) {
                                return true;
                            }
                        }
                    }
                }
                case 1 -> nodes.add(node.rhs);
                case 2 -> {
                    nodes.add(node.lhs);
                    nodes.add(node.rhs);
                }
                default -> {
                    for (int i = 0; i < node.paramCount; i++) {
                        nodes.add(node.args.getQuick(i));
                    }
                }
            }
        }
        return false;
    }

    /**
     * True only when {@code compdevNode} is a compile-time numeric constant whose double value is
     * non-negative and finite - the sole sdt compdev shape the {@code sdt(NDd)} keep-flag window
     * function accepts (it re-validates the same way at runtime).
     * A non-constant (bind-variable / runtime), non-numeric, negative, NaN, or infinite compdev returns
     * false, so the total sdt gate throws a specific "constant, non-negative finite compdev" error instead of
     * migrating (sdt has no cursor fallback).
     */
    private boolean isConstantSdtCompdev(ExpressionNode compdevNode, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (compdevNode == null) {
            return false;
        }
        Function func = null;
        try {
            func = functionParser.parseFunction(compdevNode, EmptyRecordMetadata.INSTANCE, sqlExecutionContext);
            if (!func.isConstant()) {
                return false;
            }
            final int tag = ColumnType.tagOf(func.getType());
            if (tag != ColumnType.DOUBLE && tag != ColumnType.FLOAT
                    && tag != ColumnType.INT && tag != ColumnType.LONG
                    && tag != ColumnType.SHORT && tag != ColumnType.BYTE) {
                return false;
            }
            final double compdev = func.getDouble(null);
            return compdev >= 0 && Numbers.isFinite(compdev);
        } catch (SqlException e) {
            if (hasUnresolvableSdtCompdevReference(compdevNode, sqlExecutionContext)) {
                return false;
            }
            throw e;
        } finally {
            Misc.free(func);
        }
    }

    /**
     * True when {@code model} projects an aggregation (GROUP BY / SAMPLE BY result, DISTINCT, or a
     * group-by function column). A window keep-flag cannot be injected into such a model, so
     * {@link #desugarSubsample} adds an outer projection/window wrapper.
     */
    private boolean isAggregationContext(IQueryModel model, IQueryModel nested) {
        if (model.getGroupBy().size() > 0 || model.isDistinct() || nested.getGroupBy().size() > 0) {
            return true;
        }
        final ObjList<QueryColumn> cols = model.getBottomUpColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            final QueryColumn col = cols.getQuick(i);
            if (col instanceof WindowExpression) {
                continue;
            }
            final ExpressionNode ast = col.getAst();
            if (ast != null && hasGroupByFunc(sqlNodeStack, functionParser.getFunctionFactoryCache(), ast)) {
                return true;
            }
        }
        return false;
    }

    private IQueryModel desugarUniformSubsample(
            IQueryModel model,
            IQueryModel nested,
            ExpressionNode subsample,
            ExpressionNode timestamp,
            CharSequence windowTsToken
    ) throws SqlException {
        // uniform(N) window call. paramCount == 1 => the argument lives in rhs (ExpressionNode invariant).
        final ExpressionNode uni = expressionNodePool.next().of(FUNCTION, "uniform", 0, subsample.position);
        uni.paramCount = 1;
        uni.rhs = ExpressionNode.deepClone(expressionNodePool, subsample.args.getQuick(0));
        return desugarSubsample(model, nested, timestamp, windowTsToken, uni);
    }

    private IQueryModel desugarCadenceSubsample(
            IQueryModel model,
            IQueryModel nested,
            ExpressionNode subsample,
            ExpressionNode timestamp,
            CharSequence windowTsToken
    ) throws SqlException {
        // cadence(stride[, seed]) window call. 1 arg => stride in rhs; 2 args => stride in lhs, seed in
        // rhs (ExpressionNode 2-arg invariant). The gate has proved the stride/seed are constants or bind
        // variables of accepted types (including stride 1 and a literal NULL random seed); per-execution
        // range and unset-bind validation is completed by the cadence window factory.
        final ExpressionNode cadence = expressionNodePool.next().of(FUNCTION, "cadence", 0, subsample.position);
        if (subsample.paramCount == 1) {
            cadence.paramCount = 1;
            cadence.rhs = ExpressionNode.deepClone(expressionNodePool, subsample.args.getQuick(0));
        } else {
            cadence.paramCount = 2;
            cadence.lhs = ExpressionNode.deepClone(expressionNodePool, subsample.args.getQuick(0));
            cadence.rhs = ExpressionNode.deepClone(expressionNodePool, subsample.args.getQuick(1));
        }
        return desugarSubsample(model, nested, timestamp, windowTsToken, cadence);
    }

    private IQueryModel desugarPendingSubsample(
            IQueryModel model,
            IQueryModel nested,
            ExpressionNode subsample,
            ExpressionNode timestamp,
            CharSequence windowTsToken,
            boolean hasSourceTimestamp
    ) throws SqlException {
        final int position = nested.getSubsamplePosition();
        final ExpressionNode raw = ExpressionNode.deepClone(expressionNodePool, subsample);
        final ExpressionNode call = expressionNodePool.next().of(FUNCTION, subsample.token, 0, subsample.position);
        final IQueryModel result = desugarSubsample(model, nested, timestamp, windowTsToken, call);
        call.windowExpression.setPendingSubsample(raw, position, hasSourceTimestamp);
        return result;
    }

    private void bindPendingSubsampleColumns(IQueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (!(columns.getQuick(i) instanceof WindowExpression window) || !window.isSubsampleProjectionPending()) {
                continue;
            }
            final ExpressionNode raw = window.getPendingSubsample();
            final boolean isSdt = Chars.equalsIgnoreCase(raw.token, "sdt");
            final boolean hasTimestamp = window.getOrderBy().size() > 0;
            if (isSdt && !hasTimestamp) {
                throw subsampleTimestampMissing(raw.position, window.hasSubsampleSourceTimestamp());
            }
            final QueryColumn value = resolveVisibleSubsampleColumnOrThrow(model.getNestedModel(), raw.args.getQuick(0));
            if (!hasTimestamp) {
                throw subsampleTimestampMissing(window.getSubsamplePosition(), window.hasSubsampleSourceTimestamp());
            }
            final ExpressionNode call = window.getAst();
            final ExpressionNode ts = nextLiteral(window.getOrderBy().getQuick(0).token, raw.position);
            final ExpressionNode valueRef = nextLiteral(value.getAlias(), raw.args.getQuick(0).position);
            if (isSdt) {
                final ExpressionNode compdev = ExpressionNode.deepClone(expressionNodePool, raw.args.getQuick(1));
                if (!isConstantSdtCompdev(compdev, executionContext)) {
                    throw SqlException.$(compdev == null ? raw.position : compdev.position,
                            "SUBSAMPLE sdt requires a constant, non-negative finite compdev");
                }
                call.paramCount = 3;
                call.args.add(compdev);
                call.args.add(valueRef);
                call.args.add(ts);
                window.setPendingSubsample(null, 0, false);
            } else {
                // Only these bound references participate in normal SELECT literal translation.
                // Codegen supplies independently cloned target/gap arguments after its actual-type gate.
                call.paramCount = 2;
                call.lhs = ts;
                call.rhs = valueRef;
                window.setSubsampleProjectionPending(false);
            }
        }
    }

    /**
     * Chooses the keep-flag helper alias for a wildcard SUBSAMPLE projection. Desugaring runs before
     * rewriteSelectClause expands wildcards, so at this point {@code model.getAliasToColumnMap()} holds
     * only the raw '*' column - not the names the expansion will import into the window model, where
     * the helper column is inserted last and collides with a same-named user column. This collector
     * mirrors the expansion instead: explicit projection aliases and every wildcard-imported source
     * name are fed, in projection order, through the same {@link SqlUtil#createColumnAlias} algorithm
     * the expansion's dedup uses, so join-duplicate suffixed variants (the second join branch's
     * __keep_subsample becomes __keep_subsample1) are reserved exactly as the expansion will assign
     * them. Reserving a name the expansion never assigns only escapes the helper further, which is
     * harmless; the reserved set can never miss a name the expansion assigns in the __keep_subsample*
     * family. A subquery/CTE wrapper source contributes only the names its projection exports into a
     * wildcard (see {@link #reserveSubsampleSourceNames}): an inner keep column excluded from wildcard
     * expansion is reserved inside its own projection scope but never exported, so the outer helper
     * sees FEWER reserved names than a flat walk would produce, which is exactly right because the
     * expansion never imports that column either.
     */
    private CharSequence chooseSubsampleKeepAlias(IQueryModel model, IQueryModel nested) {
        final SubsampleNameScope scope = resetSubsampleNameScope(0);
        reserveSubsampleProjectionNames(model.getBottomUpColumns(), nested, null);
        return SqlUtil.createColumnAlias(
                characterStore,
                "__keep_subsample",
                -1,
                scope.reservedAliases,
                scope.aliasSequenceMap,
                false
        );
    }

    /**
     * Walks a projection in declared order, reserving every output name exactly as the expansion's
     * dedup will assign them. {@code fromModel} is the projection's FROM target.
     * When {@code designatedName} is non-null, returns the reserved alias
     * assigned to the column of that name imported from the primary FROM model (capture mode, used
     * by {@link #resolveWildcardSubsampleTimestampAlias}); with a null {@code designatedName} it
     * only reserves and returns null (keep-alias mode, byte-identical to the historical behavior).
     * Explicit aliases that the expansion would import into an enclosing wildcard
     * ({@link QueryColumn#isIncludeIntoWildcard()}, the filter createSelectColumnsForWildcard0
     * applies) are also exported to the current scope so an enclosing wrapper can feed them upward.
     */
    private CharSequence reserveSubsampleProjectionNames(ObjList<QueryColumn> cols, IQueryModel fromModel, CharSequence designatedName) {
        for (int i = 0, n = cols.size(); i < n; i++) {
            final QueryColumn qc = cols.getQuick(i);
            final ExpressionNode ast = qc.getAst();
            if (ast != null && ast.isWildcard()) {
                final CharSequence captured = reserveSubsampleWildcardNames(ast.token, fromModel, designatedName);
                if (captured != null) {
                    return captured;
                }
            } else {
                final CharSequence reserved = reserveSubsampleOutputName(qc.getAlias());
                if (qc.isIncludeIntoWildcard()) {
                    exportSubsampleName(reserved);
                }
                if (designatedName != null && Chars.equalsIgnoreCase(qc.getAlias(), designatedName)) {
                    return reserved;
                }
            }
        }
        return null;
    }

    /**
     * Resolves the output alias a designated timestamp receives through a wildcard projection by
     * mirroring the expansion's in-order alias dedup (the {@link #chooseSubsampleKeepAlias}
     * technique). An explicit literal column that references the designated timestamp (qualified
     * against the primary FROM model, same rule as {@link #findDesignatedTimestampProjection})
     * carries designation under the first free variant of its alias at that point of the expansion
     * (an earlier wildcard over another join branch may already own the bare name: SELECT b.*, a.ts
     * exposes a.ts as ts1); otherwise the wildcard importing the primary model carries it under the
     * first free variant of its name at that point of the expansion.
     * Returns null when no projection column exposes the designated timestamp - the caller reports
     * the documented hidden-timestamp error, matching the explicit-projection contract.
     */
    private CharSequence resolveWildcardSubsampleTimestampAlias(IQueryModel model, IQueryModel fromModel, CharSequence sourceTimestamp) {
        resetSubsampleNameScope(0);
        final ObjList<QueryColumn> bottomUp = model.getBottomUpColumns();
        final ObjList<QueryColumn> cols = bottomUp.size() > 0 ? bottomUp : model.getColumns();
        for (int i = 0, n = cols.size(); i < n; i++) {
            final QueryColumn qc = cols.getQuick(i);
            final ExpressionNode ast = qc.getAst();
            if (ast != null && ast.isWildcard()) {
                final CharSequence captured = reserveSubsampleWildcardNames(ast.token, fromModel, sourceTimestamp);
                if (captured != null) {
                    return captured;
                }
            } else if (ast != null && ast.type == LITERAL && isDesignatedTimestampReference(ast.token, sourceTimestamp, fromModel)) {
                return reserveSubsampleOutputName(qc.getAlias());
            } else {
                reserveSubsampleOutputName(qc.getAlias());
            }
        }
        return null;
    }

    /**
     * Reserves the names a single wildcard imports: all of {@code fromModel}'s join models for '*',
     * only the alias-resolved join model for 't.*' (mirroring createSelectColumnsForWildcard). The
     * model-alias indexes the expansion consults are populated by resolveJoinColumns, which runs
     * AFTER rewriteSubsample, so the 't.*' prefix is matched against each join model's alias/table
     * name - the same values collectModelAlias will register. {@code fromModel} must be the FROM
     * target the wildcard's projection selects from, never the projection model itself: the
     * expansion resolves the prefix against that model's join list, and a projection model carries
     * neither the table name nor (for an unaliased FROM) the alias. An unresolvable prefix
     * reserves nothing: the expansion throws "invalid table alias" before any helper collision
     * could matter.
     */
    private CharSequence reserveSubsampleWildcardNames(CharSequence token, IQueryModel fromModel, CharSequence designatedName) {
        if (fromModel == null) {
            return null;
        }
        final ObjList<IQueryModel> joinModels = fromModel.getJoinModels();
        final int dot = Chars.indexOfLastUnquoted(token, '.');
        if (dot > -1) {
            int lo = 0;
            int hi = dot;
            if (token.charAt(lo) == '"' && token.charAt(hi - 1) == '"') {
                lo++;
                hi--;
            }
            for (int j = 0, z = joinModels.size(); j < z; j++) {
                final IQueryModel jm = joinModels.getQuick(j);
                final ExpressionNode aliasExpr = jm.getAlias() != null ? jm.getAlias() : jm.getTableNameExpr();
                if (aliasExpr != null && Chars.equalsIgnoreCase(aliasExpr.token, token, lo, hi)) {
                    // only the primary FROM model (joinModels[0]) can own the designated timestamp;
                    // a wildcard over any other branch reserves names without capturing
                    return reserveSubsampleSourceNames(jm, j == 0 ? designatedName : null);
                }
            }
        } else {
            for (int j = 0, z = joinModels.size(); j < z; j++) {
                final CharSequence captured = reserveSubsampleSourceNames(joinModels.getQuick(j), j == 0 ? designatedName : null);
                if (captured != null) {
                    return captured;
                }
            }
        }
        return null;
    }

    /**
     * Reserves the output names of one wildcard source model, exactly as the recursive
     * rewriteSelectClause expansion resolves it. The branches are checked in this order:
     * <ol>
     * <li>a projection (bottom-up columns present) contributes its explicit aliases and re-expands
     * its own nested wildcards against its own FROM model;</li>
     * <li>a column-less subquery/CTE wrapper whose nested model is a projection (the NONE model
     * SqlParser.parseFromClause, the WITH clause and view inlining build, plus the synthetic
     * wrappers of wrapInSubQuery, createWrapperModel and the artificial-star subquery - every
     * producer places the projection directly under the NONE model) contributes that projection's
     * post-dedup output names in order: the projection is walked in an isolated scope one level
     * deeper (so an inner 't.*' resolves against the inner FROM and inner collisions dedup only
     * against each other, as the depth-first expansion refreshes the wrapper from the rewritten
     * projection), and the names it exports into a wildcard are then fed through the current scope,
     * where the one equal to the boundary-visible {@code designatedName} yields the outer alias;</li>
     * <li>an enumerated leaf table or unnest (no nested model) contributes its wildcard column
     * names. A model with a nested model never takes this branch: its field maps are copies derived
     * by rewriteTopLevelLiteralsToFunctions, and the copied entries include the raw wildcard
     * literals a leaf never holds;</li>
     * <li>any other column-less pass-through wrapper delegates to its nested model.</li>
     * </ol>
     * Each wrapper level re-walks its whole subtree, and findVisibleSubsampleTimestamp already
     * re-walks once per level, so a chain of k wrappers (a desugared inner SUBSAMPLE alone adds
     * three synthetic levels) costs O(k^2) reservations. The nesting depth is bounded by the parsed
     * query, so the cost is accepted; caching per-level results would have to re-derive the
     * isolation invariant above and is deliberately not done.
     */
    private CharSequence reserveSubsampleSourceNames(IQueryModel srcModel, CharSequence designatedName) {
        if (srcModel == null) {
            return null;
        }
        final ObjList<QueryColumn> cols = srcModel.getBottomUpColumns();
        if (cols.size() > 0) {
            // subquery/CTE source: its outputs arrive under their (parse-final) aliases, so the
            // designated column is matched by name at this boundary - findVisibleSubsampleTimestamp
            // already resolved the boundary-visible name, including any rename inside the subquery
            return reserveSubsampleProjectionNames(cols, srcModel.getNestedModel(), designatedName);
        }
        final IQueryModel nested = srcModel.getNestedModel();
        if (nested == null) {
            final ObjList<CharSequence> wildcardNames = srcModel.getWildcardColumnNames();
            for (int j = 0, z = wildcardNames.size(); j < z; j++) {
                final CharSequence name = wildcardNames.getQuick(j);
                final QueryColumn qc = srcModel.getAliasToColumnMap().get(name);
                if (qc == null || qc.isIncludeIntoWildcard()) {
                    final CharSequence reserved = reserveSubsampleOutputName(name);
                    exportSubsampleName(reserved);
                    if (designatedName != null && Chars.equalsIgnoreCase(name, designatedName)) {
                        return reserved;
                    }
                }
            }
            return null;
        }
        if (nested.getBottomUpColumns().size() > 0) {
            final int depth = subsampleNameScopeDepth;
            final SubsampleNameScope innerScope = resetSubsampleNameScope(depth + 1);
            reserveSubsampleSourceNames(nested, null);
            subsampleNameScopeDepth = depth;
            // Feed the child's export list to completion before anything can push depth + 1 again:
            // sibling wrappers (join branches) are walked sequentially, so the pooled scope at
            // depth + 1 is not reused until this loop has finished reading it.
            final ObjList<CharSequence> exportedNames = innerScope.exportedNames;
            for (int j = 0, z = exportedNames.size(); j < z; j++) {
                final CharSequence name = exportedNames.getQuick(j);
                final CharSequence reserved = reserveSubsampleOutputName(name);
                exportSubsampleName(reserved);
                if (designatedName != null && Chars.equalsIgnoreCase(name, designatedName)) {
                    return reserved;
                }
            }
            return null;
        }
        return reserveSubsampleSourceNames(nested, designatedName);
    }

    /**
     * Feeds one output name through the expansion's dedup algorithm and records the assigned alias
     * in the current scope, so later duplicates chain to the same suffixed variants the real
     * expansion will pick.
     */
    private CharSequence reserveSubsampleOutputName(CharSequence name) {
        final SubsampleNameScope scope = subsampleNameScopes.getQuick(subsampleNameScopeDepth);
        final CharSequence alias = SqlUtil.createColumnAlias(
                characterStore,
                name,
                Chars.indexOfLastUnquoted(name, '.'),
                scope.reservedAliases,
                scope.aliasSequenceMap,
                false
        );
        scope.reservedAliases.add(alias);
        return alias;
    }

    /**
     * Records an alias the current projection level exposes to an enclosing wildcard. Scope 0 has
     * no enclosing wrapper reading its list; the entries are simply discarded on the next reset.
     */
    private void exportSubsampleName(CharSequence alias) {
        subsampleNameScopes.getQuick(subsampleNameScopeDepth).exportedNames.add(alias);
    }

    /**
     * Makes {@code depth} the current mirror scope with an empty namespace, growing the pool on
     * first use of a nesting level. Both mirror entry points reset to depth 0 so a scope left dirty
     * by an earlier compilation can never leak into the next one.
     */
    private SubsampleNameScope resetSubsampleNameScope(int depth) {
        while (subsampleNameScopes.size() <= depth) {
            subsampleNameScopes.add(new SubsampleNameScope());
        }
        final SubsampleNameScope scope = subsampleNameScopes.getQuick(depth);
        scope.clear();
        subsampleNameScopeDepth = depth;
        return scope;
    }

    /**
     * Carries source columns needed by the final ORDER BY across SUBSAMPLE's projection boundary.
     * Leave output aliases and ordinal keys for the normal ORDER BY rewrite. For other literals,
     * let the normal SELECT rewrite resolve the original reference (including join ambiguity and
     * table qualification), then order by its private alias above the keep filter. Do not move
     * expression evaluation or sorting below SUBSAMPLE, or widen an aggregation's grouping keys.
     */
    private IQueryModel addSubsampleOrderColumns(
            IQueryModel model,
            IQueryModel nested,
            CharSequence keepAlias,
            CharSequence timestampAlias
    ) throws SqlException {
        if (model.getOrderBy().size() == 0 && nested.getOrderBy().size() == 0) {
            return null;
        }
        final CharSequence sourceTimestamp = findVisibleSubsampleTimestamp(nested);
        final SubsampleNameScope scope = resetSubsampleNameScope(0);
        reserveSubsampleProjectionNames(model.getBottomUpColumns(), nested, null);
        scope.reservedAliases.add(keepAlias);
        final IQueryModel orderColumns = queryModelPool.next();
        rewriteSubsampleOrderReferences(model.getOrderBy(), model, orderColumns, scope, sourceTimestamp, timestampAlias);
        rewriteSubsampleOrderReferences(nested.getOrderBy(), model, orderColumns, scope, sourceTimestamp, timestampAlias);
        return orderColumns;
    }

    private void addSubsampleOrderColumnReferences(IQueryModel model, IQueryModel orderColumns) throws SqlException {
        if (orderColumns != null) {
            final ObjList<QueryColumn> columns = orderColumns.getBottomUpColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn source = columns.getQuick(i);
                final QueryColumn ref = nextColumn(source.getAlias(), false, source.getAst().position);
                ref.setGenerated(true);
                model.addBottomUpColumn(ref);
            }
        }
    }

    private void rewriteSubsampleOrderReferences(
            ObjList<ExpressionNode> orderBy,
            IQueryModel model,
            IQueryModel orderColumns,
            SubsampleNameScope scope,
            CharSequence sourceTimestamp,
            CharSequence timestampAlias
    ) throws SqlException {
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            // A declaration or another expression may share the original AST.
            final ExpressionNode root = ExpressionNode.deepClone(expressionNodePool, orderBy.getQuick(i));
            orderBy.setQuick(i, root);
            sqlNodeStack.clear();
            sqlNodeStack.push(root);
            while (!sqlNodeStack.isEmpty()) {
                final ExpressionNode node = sqlNodeStack.pop();
                if (node.type == LITERAL) {
                    // rewriteOrderByPosition interprets integer tokens against the original output.
                    if (node == root && Numbers.parseIntQuiet(node.token) != Numbers.INT_NULL) {
                        continue;
                    }
                    boolean isOutputAlias = false;
                    if (Chars.indexOfLastUnquoted(node.token, '.') == -1) {
                        for (int j = 0, z = scope.exportedNames.size(); j < z; j++) {
                            if (Chars.equalsIgnoreCase(scope.exportedNames.getQuick(j), node.token)) {
                                isOutputAlias = true;
                                break;
                            }
                        }
                    }
                    if (!isOutputAlias) {
                        // Reuse the exposed designated timestamp instead of sorting a hidden copy:
                        // dropping that copy would also drop the result's timestamp designation.
                        // An unqualified source name is only unambiguous without join branches.
                        final IQueryModel fromModel = model.getNestedModel();
                        if (timestampAlias != null && sourceTimestamp != null
                                && (fromModel.getJoinModels().size() == 1 || Chars.indexOfLastUnquoted(node.token, '.') > -1)
                                && isDesignatedTimestampReference(node.token, sourceTimestamp, fromModel)) {
                            node.token = timestampAlias;
                            continue;
                        }
                        CharSequence alias = orderColumns.getColumnNameToAliasMap().get(node.token);
                        if (alias == null) {
                            alias = SqlUtil.createColumnAlias(
                                    characterStore,
                                    "__order_subsample",
                                    -1,
                                    scope.reservedAliases,
                                    scope.aliasSequenceMap,
                                    false
                            );
                            scope.reservedAliases.add(alias);
                            final QueryColumn column = queryColumnPool.next().of(
                                    alias, ExpressionNode.deepClone(expressionNodePool, node), false
                            );
                            // Helpers must not become legal SUBSAMPLE value arguments or wildcard outputs.
                            column.setGenerated(true);
                            orderColumns.addBottomUpColumn(column);
                            model.addBottomUpColumn(column);
                        }
                        node.token = alias;
                    }
                } else if (node.type != ExpressionNode.QUERY) {
                    if (node.paramCount < 3) {
                        if (node.lhs != null) {
                            sqlNodeStack.push(node.lhs);
                        }
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                    } else {
                        for (int j = 0; j < node.paramCount; j++) {
                            sqlNodeStack.push(node.args.getQuick(j));
                        }
                    }
                }
            }
        }
    }

    /**
     * Method-agnostic tail shared by all SUBSAMPLE desugarings: wraps the pre-built keep-flag window call
     * ({@code windowCall}) in an {@code OVER (ORDER BY ts)} window column, filters on it, and re-projects
     * the original columns. The caller is responsible only for building {@code windowCall}; everything
     * below is identical regardless of algorithm.
     */
    private IQueryModel desugarSubsample(
            IQueryModel model,
            IQueryModel nested,
            ExpressionNode timestamp,
            CharSequence windowTsToken,
            ExpressionNode windowCall
    ) throws SqlException {
        // model:  SELECT <cols> FROM <nested>   (nested holds the SUBSAMPLE clause + designated timestamp)
        // The keep alias must be unique against the model's OUTPUT names. An explicit projection
        // already carries them all in model.getAliasToColumnMap(). A wildcard projection carries only
        // the raw '*' column at this point - wildcard expansion runs later, in rewriteSelectClause -
        // so the alias is chosen against the mirrored expansion namespace instead; otherwise a legal
        // user column named __keep_subsample collides when the expansion imports it into the window
        // model built below.
        final boolean wildcardProjection = hasWildcardColumn(model.getColumns()) || hasWildcardColumn(model.getBottomUpColumns());
        final CharSequence keepAlias = wildcardProjection
                ? chooseSubsampleKeepAlias(model, nested)
                : createColumnAlias("__keep_subsample", model);
        final WindowExpression keepCol = windowExpressionPool.next();
        keepCol.of(keepAlias, windowCall);
        // The keep flag is an internal helper consumed by the WHERE filter only. Exclude it from
        // wildcard expansion so it cannot leak into the output of SELECT * FROM t SUBSAMPLE <method>(...).
        keepCol.setIncludeIntoWildcard(false);
        // Mark this as the internal subsample keep flag so code generation may fuse the WHERE filter
        // into a row-selecting window cursor (skipping the per-row boolean write). This marker is the
        // ONLY thing that authorises fusion: the outer projection below drops __keep_subsample, so its
        // boolean is guaranteed never to surface in output. Hand-written window queries that filter on
        // AND project a row-selecting keep boolean are never marked, so they fall back to Filter +
        // CachedWindowLight and read the correct boolean value.
        keepCol.setSubsampleKeepFlag(true);
        windowCall.windowExpression = keepCol;
        // OVER (ORDER BY ts): the designated timestamp gives deterministic input order. In the
        // aggregation case (below) `windowTsToken` names the aggregation OUTPUT column (e.g. the
        // sampled/grouped `ts`), which survives as an ordinary column and is what the window orders by.
        // `windowTsToken` is the designated timestamp alias visible on the completed projection.
        if (timestamp != null) {
            final ExpressionNode orderByTs = expressionNodePool.next().of(LITERAL, windowTsToken, 0, timestamp.position);
            keepCol.addOrderBy(orderByTs, IQueryModel.ORDER_DIRECTION_ASCENDING);
        }

        // The SUBSAMPLE clause is now expressed by the window + filter; no residual clause reaches codegen.
        nested.setSubsample(null, 0);

        // SUBSAMPLE operates on the completed projection. Always place the keep window above `model`
        // so projected aliases, casts, expressions, aggregate outputs, and join disambiguation are the
        // values seen by both validation and execution.
        final boolean aggregation = isAggregationContext(model, nested);
        final int projectedColumnCount = model.getBottomUpColumns().size();
        final IQueryModel orderColumns = aggregation ? null : addSubsampleOrderColumns(model, nested, keepAlias, windowTsToken);
        final IQueryModel windowModel = queryModelPool.next();
        windowModel.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
        windowModel.setNestedModel(wrapInSubQuery(model));
        windowModel.setNestedModelIsSubQuery(true);
        windowModel.setModelPosition(model.getModelPosition());
        final ObjList<QueryColumn> projectedCols = model.getBottomUpColumns();
        if (wildcardProjection) {
            // Select the completed projection once. Copying the raw `*` plus explicit aliases would
            // re-expand the wildcard at every synthetic layer (`x`, `x1`, `x2`, ...). This holds for
            // aggregation projections too (DISTINCT *, GROUP-BY-all-keys with *, `*, aggfn()`): the
            // star sits above wrapInSubQuery(model), so it enumerates the completed aggregation
            // output, and the keep flag stays excluded from every wildcard expansion below.
            SqlUtil.addSelectStar(windowModel, queryColumnPool, expressionNodePool);
        } else {
            for (int i = 0; i < projectedColumnCount; i++) {
                windowModel.addBottomUpColumn(nextColumn(projectedCols.getQuick(i).getAlias()));
            }
        }
        addSubsampleOrderColumnReferences(windowModel, orderColumns);
        // Explicit-projection aggregation rewriting requires the artificial-star filter to see the
        // keep flag while column maps are rebuilt; the explicit outer enumeration below drops it
        // again, so it cannot surface. A real wildcard above the keep window and
        // isIncludeIntoWildcard(true) are mutually exclusive: with a star in windowModel/outerModel
        // the flag would import the helper into the final output metadata, so wildcard projections
        // (aggregating or not) keep it excluded and the WHERE resolves the helper against
        // windowModel's explicit keep column instead.
        if (aggregation && !wildcardProjection) {
            keepCol.setIncludeIntoWildcard(true);
        }
        windowModel.addBottomUpColumn(keepCol);

        // Keep WHERE on a SELECT_MODEL_NONE boundary: rewriteSelectClause0 rebuilds projecting models
        // and would otherwise drop the source whereClause while splitting out the window layer.
        final IQueryModel keepFilterWrap = wrapInSubQuery(windowModel);
        keepFilterWrap.setWhereClause(expressionNodePool.next().of(LITERAL, keepAlias, 0, 0));
        if (!aggregation && timestamp != null) {
            // Keep ts live for outer temporal consumers and retain the input's ordering boundary.
            // This synthetic reference must not declare timestamp order: the keep window returns
            // rows in input order, which can differ from its OVER (ORDER BY ts) traversal.
            keepFilterWrap.setTimestamp(nextLiteral(windowTsToken, timestamp.position));
            keepFilterWrap.getTimestamp().isTimestampOrderInherited = true;
            keepFilterWrap.setExplicitTimestamp(true);
        }

        final IQueryModel filterModel = queryModelPool.next();
        filterModel.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
        SqlUtil.addSelectStar(filterModel, queryColumnPool, expressionNodePool);
        addSubsampleOrderColumnReferences(filterModel, orderColumns);
        filterModel.setNestedModel(keepFilterWrap);
        filterModel.setNestedModelIsSubQuery(true);
        filterModel.setModelPosition(model.getModelPosition());

        // Final projection: preserve the completed input columns and actual designation, dropping keep.
        final IQueryModel outerModel = queryModelPool.next();
        outerModel.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
        outerModel.setNestedModel(wrapInSubQuery(filterModel));
        outerModel.setNestedModelIsSubQuery(true);
        outerModel.setModelPosition(model.getModelPosition());
        final ObjList<QueryColumn> innerCols = windowModel.getBottomUpColumns();
        if (wildcardProjection) {
            SqlUtil.addSelectStar(outerModel, queryColumnPool, expressionNodePool);
        } else {
            for (int i = 0; i < projectedColumnCount; i++) {
                outerModel.addBottomUpColumn(nextColumn(innerCols.getQuick(i).getAlias()));
            }
        }
        if (!aggregation && timestamp != null) {
            outerModel.setTimestamp(nextLiteral(windowTsToken, timestamp.position));
            outerModel.getTimestamp().isTimestampOrderInherited = true;
            outerModel.setExplicitTimestamp(true);
        }

        // ORDER BY and LIMIT belong after SUBSAMPLE. The parser keeps ORDER BY on the FROM-side model
        // (`nested`), while LIMIT is owned by the projection (`model`). Recreate that shape on the
        // wrapper directly below the final projection so later ORDER BY rewriting retains it.
        final IQueryModel outerOrderModel = outerModel.getNestedModel();
        outerOrderModel.moveOrderByFrom(model);
        if (!aggregation) {
            // Aggregation rewriting installs a timestamp sort below SUBSAMPLE so ordered traversal
            // indices match its output. Preserve that internal order; only ordinary-query ORDER BY
            // belongs above the keep filter.
            outerOrderModel.moveOrderByFrom(nested);
        }
        outerModel.setLimitPosition(model.getLimitPosition());
        outerModel.moveLimitFrom(model);

        // Bubble up the union model so set operations apply to the rewritten (outer) model.
        final IQueryModel unionModel = model.getUnionModel();
        model.setUnionModel(null);
        outerModel.setUnionModel(unionModel);

        return outerModel;
    }

    /**
     * Wraps {@code inner} in a fresh SELECT_MODEL_NONE model whose single nested model is {@code inner}
     * (marked as a sub-query). This mirrors the extra boundary model the parser inserts around every
     * {@code FROM (sub-query)} - without it, hand-built stacked projections over an aggregation subquery
     * are collapsed/pruned during rewriteSelectClause (the keep window is dropped as if unreferenced).
     */
    private IQueryModel wrapInSubQuery(IQueryModel inner) {
        final IQueryModel wrapper = queryModelPool.next();
        wrapper.setNestedModel(inner);
        wrapper.setNestedModelIsSubQuery(true);
        wrapper.setModelPosition(inner.getModelPosition());
        return wrapper;
    }

    /**
     * Copies the SAMPLE BY FROM-TO interval into a WHERE clause if no WHERE clause over designated
     * timestamps has been provided.
     * <p>
     * This is to allow for the generation of an interval scan and minimise reading of un-needed data.
     */
    private void rewriteSampleByFromTo(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        IQueryModel curr;
        IQueryModel fromToModel;
        IQueryModel whereModel = null;
        ExpressionNode sampleFrom;
        ExpressionNode sampleTo;

        // extract sample from-to expressions
        // these should be in the nested model
        fromToModel = model.getNestedModel();
        if (fromToModel == null) {
            return;
        }

        sampleFrom = fromToModel.getSampleByFrom();
        sampleTo = fromToModel.getSampleByTo();

        // interpret FROM/TO as local time in the specified timezone
        ExpressionNode timezoneName = fromToModel.getSampleByTimezoneName();
        if (timezoneName != null && !isUTC(timezoneName.token)) {
            if (sampleFrom != null) {
                sampleFrom = createToUtcCall(sampleFrom, timezoneName);
            }
            if (sampleTo != null) {
                sampleTo = createToUtcCall(sampleTo, timezoneName);
            }
        }

        // if from-to is present
        if (sampleFrom != null || sampleTo != null) {
            curr = model;
            ExpressionNode whereClause = null;
            while (curr != null && whereClause == null) {
                whereClause = curr.getWhereClause();
                if (whereClause != null) {
                    whereModel = curr;
                }
                curr = curr.getNestedModel();
            }

            // Add TO-FROM interval to WHERE clause.
            // If WHERE present and already contains a timestamp clause,
            // add it anyway, as it will be ANDed with the existing clause narrowing down existing filtering.

            ExpressionNode intervalClause;
            ExpressionNode timestamp = fromToModel.getTimestamp();
            IQueryModel toAddWhereClause = fromToModel;

            if (timestamp == null) {
                // we probably need to check for a where clause
                if (whereClause != null) {
                    toAddWhereClause = whereModel;
                    timestamp = whereModel.getTimestamp();
                }
            }
            if (timestamp == null) {
                throw SqlException.$(fromToModel.getSampleBy().position, "Sample by requires a designated TIMESTAMP");
            }

            if (Chars.indexOf(timestamp.token, '.') < 0) {
                // prefix the timestamp column name only if the table is not dotted
                // this is to handle cases where we use system tables, which are prefixed
                // downstream code cannot handle `"sys.telemetry.wal".created`
                // it will break in `where` optimization and later metadata lookups
                CharSequence tableName = toAddWhereClause.getTableName();
                if (tableName != null) {
                    // an aliased table is visible under its alias only, which a join requires
                    final ExpressionNode tableAlias = toAddWhereClause.getAlias();
                    if (tableAlias != null) {
                        tableName = tableAlias.token;
                    }
                    CharacterStoreEntry e = characterStore.newEntry();
                    if (Chars.indexOf(tableName, '.') != -1) {
                        // Table name has . in the name, quote it
                        e.putAscii('\"').put(tableName).putAscii("\".").put(timestamp.token);
                    } else {
                        e.put(tableName).put('.').put(timestamp.token);
                    }
                    CharSequence prefixedTimestamp = e.toImmutable();
                    timestamp = expressionNodePool.next().of(LITERAL, prefixedTimestamp, timestamp.precedence, timestamp.position);
                }
            }

            // construct an appropriate where clause
            if (sampleFrom != null && sampleTo != null) {
                ExpressionNode geqNode = expressionNodePool.next().of(OPERATION, opGeq.operator.token, opGeq.precedence, 0);
                geqNode.lhs = timestamp;
                geqNode.rhs = sampleFrom;
                geqNode.paramCount = 2;

                ExpressionNode ltNode = expressionNodePool.next().of(OPERATION, opLt.operator.token, opLt.precedence, 0);
                ltNode.lhs = timestamp;
                ltNode.rhs = sampleTo;
                ltNode.paramCount = 2;

                ExpressionNode andNode = expressionNodePool.next().of(OPERATION, opAnd.operator.token, opAnd.precedence, 0);
                andNode.lhs = geqNode;
                andNode.rhs = ltNode;
                andNode.paramCount = 2;
                intervalClause = andNode;
            } else if (sampleFrom != null) {
                ExpressionNode geqNode = expressionNodePool.next().of(OPERATION, opGeq.operator.token, opGeq.precedence, 0);
                geqNode.lhs = timestamp;
                geqNode.rhs = sampleFrom;
                geqNode.paramCount = 2;
                intervalClause = geqNode;
            } else { // sampleTo != null
                ExpressionNode ltNode = expressionNodePool.next().of(OPERATION, opLt.operator.token, opLt.precedence, 0);
                ltNode.lhs = timestamp;
                ltNode.rhs = sampleTo;
                ltNode.paramCount = 2;
                intervalClause = ltNode;
            }

            if (whereClause != null) {
                ExpressionNode andNode = expressionNodePool.next().of(OPERATION, "and", 15, 0);
                andNode.lhs = intervalClause;
                andNode.rhs = whereClause;
                andNode.paramCount = 2;
                toAddWhereClause.setWhereClause(andNode);
            } else {
                toAddWhereClause.setWhereClause(intervalClause);
            }
        }

        // recurse
        rewriteSampleByFromTo(fromToModel.getNestedModel());

        // join
        for (int i = 1, n = fromToModel.getJoinModels().size(); i < n; i++) {
            IQueryModel joinModel = fromToModel.getJoinModels().getQuick(i);
            rewriteSampleByFromTo(joinModel.getNestedModel());
        }

        // union
        rewriteSampleByFromTo(model.getUnionModel());
    }

    private @Nullable QueryColumn rewriteSelect0HandleFunction(
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback,
            QueryColumn qc,
            IQueryModel selectModel,
            IQueryModel windowModel,
            IQueryModel outerVirtualModel,
            IQueryModel distinctModel,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel,
            boolean useOuterModel,
            IQueryModel groupByModel,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions,
            ExpressionNode sampleBy,
            IQueryModel cursorModel,
            IQueryModel windowJoinModel,
            IQueryModel horizonJoinModel,
            boolean isWindowJoin,
            boolean isHorizonJoin
    ) throws SqlException {
        // when column is direct call to aggregation function, such as
        // select sum(x) ...
        // we can add it to group-by model right away
        if (qc.isWindowExpression()) {
            ExpressionNode ast = qc.getAst();

            // Validate that PARTITION BY and ORDER BY don't contain window functions
            validateNoWindowFunctionsInWindowSpec((WindowExpression) qc);

            // Extract any nested window functions from arguments to inner window model
            extractAndRegisterNestedWindowFunctions(ast, translatingModel, innerVirtualModel, baseModel, 0);

            // Compute hash once for both duplicate check and registration
            int hash = ExpressionNode.deepHashCode(ast);

            // Check for duplicate window column using O(1) hash lookup
            CharSequence existingAlias = findDuplicateWindowFunction(ast, hash);

            QueryColumn ref;
            if (existingAlias != null) {
                // Duplicate found - create reference to existing window column
                ref = nextColumn(qc.getAlias(), existingAlias, qc.isIncludeIntoWildcard());
            } else {
                // Not a duplicate - add to window model and register in hash map
                windowModel.addBottomUpColumn(qc);
                registerWindowFunction(qc, hash);
                ref = nextColumn(qc.getAlias());
            }
            outerVirtualModel.addBottomUpColumn(ref);
            distinctModel.addBottomUpColumn(ref);
            // ensure literals referenced by window column are present in nested models
            emitLiterals(ast, translatingModel, innerVirtualModel, baseModel, true, true, false);
            return null;
        } else if (functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token)) {
            ExpressionNode ast = qc.getAst();

            IntList groupingArgKeyPositions = null;
            if (Chars.equalsIgnoreCase(ast.token, "grouping_id") || Chars.equalsIgnoreCase(ast.token, "grouping")) {
                groupingArgKeyPositions = resolveGroupingAliases(
                        ast,
                        baseModel,
                        groupByModel,
                        groupByNodes,
                        groupByAliases,
                        groupingAliasExpressions
                );
            }

            // Add missing table prefixes BEFORE extracting nested windows
            // because addMissingTablePrefixesForGroupByQueries validates columns against baseModel
            addMissingTablePrefixesForGroupByQueries(ast, baseModel, innerVirtualModel);
            if (groupingArgKeyPositions != null) {
                qc.setGroupingArgKeyPositions(groupingArgKeyPositions);
            }

            // Extract any nested window functions from arguments to inner window model
            extractAndRegisterNestedWindowFunctions(ast, translatingModel, innerVirtualModel, baseModel, 0);

            // Only search for existing column if we'll actually use the result
            if (useOuterModel) {
                CharSequence matchingCol = findColumnByAst(groupByNodes, groupByAliases, ast);
                if (matchingCol != null) {
                    QueryColumn ref = nextColumn(qc.getAlias(), matchingCol, qc.isIncludeIntoWildcard());
                    ref = ensureAliasUniqueness(outerVirtualModel, ref);
                    outerVirtualModel.addBottomUpColumn(ref);
                    distinctModel.addBottomUpColumn(ref);
                    return null;
                }
            }
            IQueryModel aggModel = isWindowJoin ? windowJoinModel : (isHorizonJoin ? horizonJoinModel : groupByModel);

            qc = ensureAliasUniqueness(aggModel, qc);
            aggModel.addBottomUpColumn(qc);

            groupByNodes.add(deepClone(expressionNodePool, ast));
            groupByAliases.add(qc.getAlias());

            // group-by column references might be needed when we have
            // outer model supporting arithmetic such as:
            // select sum(a)+sum(b) ...
            QueryColumn ref = nextColumn(qc.getAlias());
            // it is possible to order by a group-by column, which isn't referenced by
            // the SQL projection. In this case we need to preserve the wildcard visibility
            ref.setIncludeIntoWildcard(qc.isIncludeIntoWildcard());
            outerVirtualModel.addBottomUpColumn(ref);
            distinctModel.addBottomUpColumn(ref);
            if (!isWindowJoin && !isHorizonJoin) {
                // sample-by implementation requires innerVirtualModel
                emitLiterals(ast, translatingModel, innerVirtualModel, baseModel, sampleBy != null, false, false);
            }
            return null;
        } else if (functionParser.getFunctionFactoryCache().isCursor(qc.getAst().token)) {
            // this is a select on projection, e.g. something like
            // select a, b, c, (select 1 from tab) from tab2
            addCursorFunctionAsCrossJoin(
                    qc.getAst(),
                    qc.getAlias(),
                    cursorModel,
                    innerVirtualModel,
                    isWindowJoin ? windowJoinModel : (isHorizonJoin ? horizonJoinModel : translatingModel),
                    baseModel,
                    sqlExecutionContext,
                    sqlParserCallback
            );
            return null;
        }
        return qc;
    }

    private boolean baseModelHasColumn(IQueryModel baseModel, CharSequence columnName) {
        if (baseModel.getAliasToColumnMap().contains(columnName)) {
            return true;
        }
        ObjList<IQueryModel> joinModels = baseModel.getJoinModels();
        for (int i = 0, n = joinModels.size(); i < n; i++) {
            if (joinModels.getQuick(i).getAliasToColumnMap().contains(columnName)) {
                return true;
            }
        }
        return false;
    }

    private boolean containsGroupingFunction(ObjList<QueryColumn> columns) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (containsGroupingFunction(columns.getQuick(i).getAst())) {
                return true;
            }
        }
        return false;
    }

    private boolean containsGroupingFunction(ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == FUNCTION
                && (Chars.equalsIgnoreCase(node.token, "grouping")
                || Chars.equalsIgnoreCase(node.token, "grouping_id"))) {
            return true;
        }
        if (node.args != null) {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                if (containsGroupingFunction(node.args.getQuick(i))) {
                    return true;
                }
            }
        }
        return containsGroupingFunction(node.lhs) || containsGroupingFunction(node.rhs);
    }

    private int findGroupingKeyPosition(
            ExpressionNode argument,
            IQueryModel baseModel,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases
    ) {
        if (argument.type == LITERAL) {
            for (int i = 0, n = groupByAliases.size(); i < n; i++) {
                if (Chars.equalsIgnoreCase(groupByAliases.getQuick(i), argument.token)) {
                    return i;
                }
            }
            ExpressionNode aliasExpression = groupingAliasExpressions.get(argument.token);
            if (aliasExpression != null
                    && (aliasExpression.type != LITERAL || !Chars.equalsIgnoreCase(aliasExpression.token, argument.token))) {
                int keyPosition = findColumnIdxByAst(groupByNodes, aliasExpression);
                if (keyPosition >= 0) {
                    return keyPosition;
                }
            }
        }
        return findColumnIdxByAst(groupByNodes, argument);
    }

    private boolean isGroupingKeyAlwaysPresent(IQueryModel groupByModel, int keyPosition) {
        if (groupByModel.hasGroupingSets()) {
            ObjList<IntList> groupingSets = groupByModel.getGroupingSets();
            for (int i = 0, n = groupingSets.size(); i < n; i++) {
                if (!groupingSets.getQuick(i).contains(keyPosition)) {
                    return false;
                }
            }
        }
        return true;
    }

    private ExpressionNode resolveGroupingAlias(
            ExpressionNode argument,
            IQueryModel baseModel,
            IQueryModel groupByModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions
    ) {
        if (argument != null && argument.type == LITERAL) {
            for (int i = 0, n = groupByAliases.size(); i < n; i++) {
                if (Chars.equalsIgnoreCase(groupByAliases.getQuick(i), argument.token)) {
                    ExpressionNode resolved = deepClone(expressionNodePool, groupByNodes.getQuick(i));
                    resolved.position = argument.position;
                    return resolved;
                }
            }
            ExpressionNode aliasExpression = groupingAliasExpressions.get(argument.token);
            if (aliasExpression != null
                    && (aliasExpression.type != LITERAL || !baseModelHasColumn(baseModel, argument.token))) {
                int keyPosition = findColumnIdxByAst(groupByNodes, aliasExpression);
                // An expression key can be rolled up only through an ordinal or an alias, and
                // the GROUP BY alias match above resolves both, so this key is in every set.
                assert keyPosition < 0 || aliasExpression.type == LITERAL || isGroupingKeyAlwaysPresent(groupByModel, keyPosition);
                if (keyPosition >= 0) {
                    ExpressionNode resolved = deepClone(expressionNodePool, aliasExpression);
                    resolved.position = argument.position;
                    return resolved;
                }
            }

        }
        return argument;
    }

    private IntList resolveGroupingAliases(
            ExpressionNode ast,
            IQueryModel baseModel,
            IQueryModel groupByModel,
            ObjList<ExpressionNode> groupByNodes,
            ObjList<CharSequence> groupByAliases,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions
    ) throws SqlException {
        IntList keyPositions = new IntList(ast.paramCount);
        if (ast.paramCount == 1) {
            keyPositions.add(findGroupingKeyPosition(ast.rhs, baseModel, groupingAliasExpressions, groupByNodes, groupByAliases));
            ast.rhs = resolveGroupingAlias(ast.rhs, baseModel, groupByModel, groupByNodes, groupByAliases, groupingAliasExpressions);
        } else if (ast.paramCount == 2) {
            keyPositions.add(findGroupingKeyPosition(ast.lhs, baseModel, groupingAliasExpressions, groupByNodes, groupByAliases));
            keyPositions.add(findGroupingKeyPosition(ast.rhs, baseModel, groupingAliasExpressions, groupByNodes, groupByAliases));
            ast.lhs = resolveGroupingAlias(ast.lhs, baseModel, groupByModel, groupByNodes, groupByAliases, groupingAliasExpressions);
            ast.rhs = resolveGroupingAlias(ast.rhs, baseModel, groupByModel, groupByNodes, groupByAliases, groupingAliasExpressions);
        } else {
            for (int i = ast.paramCount - 1; i >= 0; i--) {
                keyPositions.add(findGroupingKeyPosition(
                        ast.args.getQuick(i),
                        baseModel,
                        groupingAliasExpressions,
                        groupByNodes,
                        groupByAliases
                ));
            }
            for (int i = 0, n = ast.paramCount; i < n; i++) {
                ast.args.setQuick(i, resolveGroupingAlias(ast.args.getQuick(i), baseModel, groupByModel, groupByNodes, groupByAliases, groupingAliasExpressions));
            }
        }
        return keyPositions;
    }

    // A GROUPING() nested in an expression resolves its SELECT alias arguments before the
    // table prefixes are added, as a top-level one does in rewriteSelect0HandleFunction().
    // Its key positions are left to GroupingFunction, which matches arguments to keys by
    // column; an alias key is the same column as the key it names.
    private void resolveNestedGroupingFunctions(
            ExpressionNode node,
            IQueryModel baseModel,
            IQueryModel groupByModel,
            LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions
    ) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == FUNCTION
                && (Chars.equalsIgnoreCase(node.token, "grouping") || Chars.equalsIgnoreCase(node.token, "grouping_id"))) {
            resolveGroupingAliases(node, baseModel, groupByModel, groupByNodes, groupByAliases, groupingAliasExpressions);
            return;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            resolveNestedGroupingFunctions(node.args.getQuick(i), baseModel, groupByModel, groupingAliasExpressions);
        }
        resolveNestedGroupingFunctions(node.lhs, baseModel, groupByModel, groupingAliasExpressions);
        resolveNestedGroupingFunctions(node.rhs, baseModel, groupByModel, groupingAliasExpressions);
    }

    private int rewriteSelect0HandleOperation(
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback,
            QueryColumn qc,
            boolean explicitGroupBy,
            AtomicInteger nonAggSelectCount,
            int rewriteStatus,
            IQueryModel outerVirtualModel,
            IQueryModel distinctModel,
            IQueryModel groupByModel,
            IQueryModel baseModel,
            IQueryModel innerVirtualModel,
            int columnIndex,
            IQueryModel cursorModel,
            IQueryModel translatingModel,
            IQueryModel windowJoinModel,
            IQueryModel horizonJoinModel,
            ExpressionNode sampleBy,
            IQueryModel windowModel,
            boolean isWindowJoin,
            boolean isHorizonJoin,
            @Nullable LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions
    ) throws SqlException {
        if (groupingAliasExpressions != null) {
            resolveNestedGroupingFunctions(qc.getAst(), baseModel, groupByModel, groupingAliasExpressions);
        }
        // dealing with OPERATIONs here (and FUNCTIONS that have not bailed out yet)
        if (explicitGroupBy) {
            nonAggSelectCount.incrementAndGet();
            if (isEffectivelyConstantExpression(qc.getAst())) {
                rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                rewriteStatus &= ~REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE;
                outerVirtualModel.addBottomUpColumn(qc);
                distinctModel.addBottomUpColumn(qc);
                return rewriteStatus;
            }

            final int beforeSplit = groupByModel.getBottomUpColumns().size();

            final ExpressionNode originalNode = qc.getAst();
            // add table or alias prefix to the literal arguments of this function or operator;
            // a GROUP BY key that names this column by alias or position has its own copy of
            // the AST (see cloneProjectionAstForGroupBy()), so the prefixes cannot break the
            // key's inner model references
            addMissingTablePrefixesForGroupByQueries(originalNode, baseModel, innerVirtualModel);

            // if there is explicit GROUP BY clause then we've to replace matching expressions with aliases in outer virtual model
            final ExpressionNode node = rewriteGroupBySelectExpression(originalNode, groupByModel, groupByNodes, groupByAliases);
            if (originalNode == node) {
                rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
            } else {
                if (Chars.equalsIgnoreCase(originalNode.token, qc.getAlias())) {
                    int idx = groupByAliases.indexOf(originalNode.token);
                    if (columnIndex != idx) {
                        rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                    }
                    tempBoolList.set(idx, true);
                } else {
                    rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                }
                qc.of(qc.getAlias(), node, qc.isIncludeIntoWildcard(), qc.getColumnType());
            }

            emitCursors(
                    qc.getAst(),
                    cursorModel,
                    innerVirtualModel,
                    translatingModel,
                    baseModel,
                    sqlExecutionContext,
                    sqlParserCallback
            );
            qc = ensureAliasUniqueness(outerVirtualModel, qc);
            outerVirtualModel.addBottomUpColumn(qc);
            distinctModel.addBottomUpColumn(nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0));

            // group-by column could have spit out a function call, e.g.
            // select sum(f(x)) from t -> select sum(col) from (select f(x) col) from t)
            for (int j = beforeSplit, n = groupByModel.getBottomUpColumns().size(); j < n; j++) {
                emitLiterals(
                        groupByModel.getBottomUpColumns().getQuick(j).getAst(),
                        translatingModel,
                        innerVirtualModel,
                        baseModel,
                        true,
                        false,
                        false
                );
            }
            return rewriteStatus;
        }

        // this is not a direct call to aggregation function, in which case
        // we emit aggregation function into group-by model and leave the rest in outer model
        // more specifically we are dealing with something like
        // select sum(f(x)) - sum(f(y)) from tab
        // we don't know if "f(x)" is a function call or a literal, e.g. sum(x)

        // Check for window functions nested inside operations (e.g., row_number() OVER (...)::string)
        // Window functions need to be extracted to windowModel before processing aggregates.
        // However, if the expression ALSO contains aggregate functions (like sum() OVER (...)),
        // let the aggregate handling take precedence - it may optimize to GROUP BY.
        if (checkForChildWindowFunctions(sqlNodeStack, qc.getAst()) && !checkForChildAggregates(qc.getAst())) {
            emitWindowFunctions(
                    qc.getAst(),
                    windowModel,
                    translatingModel,
                    innerVirtualModel,
                    baseModel
            );
            qc = ensureAliasUniqueness(outerVirtualModel, qc);
            outerVirtualModel.addBottomUpColumn(qc);
            distinctModel.addBottomUpColumn(nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0));
            rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
            rewriteStatus |= REWRITE_STATUS_USE_WINDOW_MODEL;
            return rewriteStatus;
        }

        IQueryModel aggModel = isWindowJoin ? windowJoinModel : (isHorizonJoin ? horizonJoinModel : groupByModel);
        final int beforeSplit = aggModel.getBottomUpColumns().size();
        if (checkForChildAggregates(qc.getAst()) || (sampleBy != null && nonAggregateFunctionDependsOn(qc.getAst(), baseModel.getTimestamp()))) {
            // push aggregates and literals outside aggregate functions
            emitAggregatesAndLiterals(
                    qc.getAst(),
                    aggModel,
                    isWindowJoin ? windowJoinModel : translatingModel,
                    innerVirtualModel,
                    baseModel,
                    groupByNodes,
                    groupByAliases
            );
            emitCursors(
                    qc.getAst(),
                    cursorModel,
                    innerVirtualModel,
                    translatingModel,
                    baseModel,
                    sqlExecutionContext,
                    sqlParserCallback
            );

            qc = ensureAliasUniqueness(outerVirtualModel, qc);
            outerVirtualModel.addBottomUpColumn(qc);
            distinctModel.addBottomUpColumn(nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0));
            if (!isWindowJoin && !isHorizonJoin) {
                for (int j = beforeSplit, n = groupByModel.getBottomUpColumns().size(); j < n; j++) {
                    emitLiterals(
                            groupByModel.getBottomUpColumns().getQuick(j).getAst(),
                            translatingModel,
                            innerVirtualModel,
                            baseModel,
                            true,
                            false,
                            false
                    );
                }
            }
            rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
        } else {
            emitCursors(
                    qc.getAst(),
                    cursorModel,
                    null,
                    translatingModel,
                    baseModel,
                    sqlExecutionContext,
                    sqlParserCallback
            );
            if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0) {
                // exclude constant columns from group-by, for example:
                // select 1, id, sum(x) from ...
                // keying map on constant '1' is unnecessary; this column can be selected
                // after the group-by in the "outerVirtualModel"
                if (isEffectivelyConstantExpression(qc.getAst())) {
                    rewriteStatus &= ~REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE;
                    outerVirtualModel.addBottomUpColumn(qc);
                    distinctModel.addBottomUpColumn(qc);
                    return rewriteStatus;
                }
            }

            // sample-by queries will still require innerVirtualModel
            if ((((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0) && sampleBy == null)) {
                qc = ensureAliasUniqueness(groupByModel, qc);
                groupByModel.addBottomUpColumn(qc);
                // group-by column references might be needed when we have
                // outer model supporting arithmetic such as:
                // select sum(a)+sum(b) ...
                // The reference keeps the wildcard visibility of qc: an ORDER BY expression
                // that the select list does not output is a hidden group-by key.
                QueryColumn ref = nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0);
                outerVirtualModel.addBottomUpColumn(ref);
                distinctModel.addBottomUpColumn(ref);
                emitLiterals(
                        qc.getAst(),
                        translatingModel,
                        innerVirtualModel,
                        baseModel,
                        false,
                        false,
                        false
                );
                // this model won't be used in group-by case; this is because
                // group-by can process virtual functions by itself. However,
                // we need innerVirtualModel complete to do the projection validation
                // We add column after literal emission/validation to avoid allowing expression
                // self-referencing and passing validation
                innerVirtualModel.addBottomUpColumn(qc);
                return rewriteStatus;
            } else if ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_JOIN_MODE) != 0) {
                qc = ensureAliasUniqueness(outerVirtualModel, qc);
                outerVirtualModel.addBottomUpColumn(qc);
                QueryColumn ref = nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0);
                distinctModel.addBottomUpColumn(ref);
                emitLiterals(
                        qc.getAst(),
                        windowJoinModel,
                        innerVirtualModel,
                        baseModel,
                        false,
                        false,
                        false
                );
                return rewriteStatus;
            } else if ((rewriteStatus & REWRITE_STATUS_USE_HORIZON_JOIN_MODE) != 0) {
                // HORIZON JOIN has GROUP BY semantics, so expression columns must be
                // evaluated within the horizon join context (for each output row including
                // offset variations), not in the outer virtual model.
                // Unlike GROUP BY, HORIZON JOIN uses JoinRecordMetadata in code generation
                // which has fully qualified column names (e.g., "p.sym"). We must preserve
                // these qualified names in the AST by using preserveQualifiedNames=true.
                qc = ensureAliasUniqueness(horizonJoinModel, qc);
                horizonJoinModel.addBottomUpColumn(qc);
                // the reference keeps the wildcard visibility of qc, as in the GROUP BY branch above
                QueryColumn ref = nextColumn(qc.getAlias(), qc.isIncludeIntoWildcard(), 0);
                outerVirtualModel.addBottomUpColumn(ref);
                distinctModel.addBottomUpColumn(ref);
                emitLiterals(
                        qc.getAst(),
                        translatingModel,
                        innerVirtualModel,
                        baseModel,
                        false,
                        false,
                        true // don't replace qualified names with aliases
                );
                return rewriteStatus;
            }

            addFunction(
                    qc,
                    baseModel,
                    isWindowJoin ? windowJoinModel : translatingModel,
                    innerVirtualModel,
                    windowModel,
                    groupByModel,
                    outerVirtualModel,
                    distinctModel
            );
        }
        return rewriteStatus;
    }

    // flatParent = true means that parent model does not have selected columns
    private IQueryModel rewriteSelectClause(
            IQueryModel model,
            boolean flatParent,
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (!model.isOptimisable()) {
            return model;
        }
        if (model.getUnionModel() != null) {
            IQueryModel oldUnion = model.getUnionModel();
            IQueryModel rewrittenUnionModel = rewriteSelectClause(oldUnion, true, sqlExecutionContext, sqlParserCallback);
            if (rewrittenUnionModel != oldUnion) {
                model.setUnionModel(rewrittenUnionModel);
            }
        }

        ObjList<IQueryModel> models = model.getJoinModels();

        for (int i = 0, n = models.size(); i < n; i++) {
            final IQueryModel m = models.getQuick(i);
            final boolean flatModel = m.getBottomUpColumns().size() == 0;
            final IQueryModel nestedModel = m.getNestedModel();
            if (nestedModel != null) {
                IQueryModel rewritten = rewriteSelectClause(nestedModel, flatModel, sqlExecutionContext, sqlParserCallback);
                if (rewritten != nestedModel) {
                    m.setNestedModel(rewritten);
                    // since we have rewritten nested model, we also have to update column hash
                    m.copyColumnsFrom(rewritten, queryColumnPool, expressionNodePool);
                } else if (!nestedModel.isOptimisable()) {
                    // Wrapper (shared model reference) was skipped by rewriteSelectClause,
                    // but the delegate's aliasToColumnMap is already populated because
                    // rewriteSelectClause traverses depth-first left-to-right (joinModels
                    // order), matching the parser's FROM-clause order. The parser/rewriter
                    // guarantees that the first tree reference to a shared model embeds the
                    // original QueryModel (processed first), and subsequent references use
                    // QueryModelWrapper. So by the time we encounter a wrapper here, its
                    // delegate has already been processed in an earlier joinModel or nested
                    // path. This invariant must be maintained by the parser for future CTE
                    // support: the first FROM-clause reference gets the original, the rest
                    // get wrappers.
                    m.copyColumnsFrom(nestedModel, queryColumnPool, expressionNodePool);
                }
            }

            if (flatModel) {
                if (flatParent && m.getSampleBy() != null) {
                    throw SqlException.$(m.getSampleBy().position, "'sample by' must be used with 'select' clause, which contains aggregate expression(s)");
                }
            } else {
                IQueryModel rewritten0 = rewriteSelectClause0(m, sqlExecutionContext, sqlParserCallback);
                if (m.isOuterRefWildcardExcluded()) {
                    LateralJoinRewriter.excludeGeneratedColumnsFromWildcard(rewritten0);
                }
                model.replaceJoinModel(i, rewritten0);
            }
        }

        // "model" is always the first in its own list of join models
        return replaceAndTransferDependents(model, models.getQuick(0));
    }

    @NotNull
    private IQueryModel rewriteSelectClause0(
            final IQueryModel model,
            SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        if (!model.isOptimisable()) {
            return model;
        }
        assert model.getNestedModel() != null;
        bindPendingSubsampleColumns(model, sqlExecutionContext);

        groupByAliases.clear();
        groupByNodes.clear();
        innerAliasWindowLiteralNames.clear();
        innerAliasWindowLiterals.clear();
        innerWindowModels.clear();
        clearWindowFunctionHashMap();

        final IQueryModel groupByModel = queryModelPool.next();
        groupByModel.setSelectModelType(IQueryModel.SELECT_MODEL_GROUP_BY);
        final IQueryModel distinctModel = queryModelPool.next();
        distinctModel.setSelectModelType(IQueryModel.SELECT_MODEL_DISTINCT);
        final IQueryModel outerVirtualModel = queryModelPool.next();
        outerVirtualModel.setSelectModelType(IQueryModel.SELECT_MODEL_VIRTUAL);
        final IQueryModel innerVirtualModel = queryModelPool.next();
        innerVirtualModel.setSelectModelType(IQueryModel.SELECT_MODEL_VIRTUAL);
        final IQueryModel windowModel = queryModelPool.next();
        windowModel.setSelectModelType(IQueryModel.SELECT_MODEL_WINDOW);
        final IQueryModel translatingModel = queryModelPool.next();
        translatingModel.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
        final IQueryModel windowJoinModel = queryModelPool.next();
        windowJoinModel.setSelectModelType(IQueryModel.SELECT_MODEL_WINDOW_JOIN);
        final IQueryModel horizonJoinModel = queryModelPool.next();
        horizonJoinModel.setSelectModelType(IQueryModel.SELECT_MODEL_HORIZON_JOIN);
        final IQueryModel lateralCountModel = queryModelPool.next();
        lateralCountModel.setSelectModelType(IQueryModel.SELECT_MODEL_VIRTUAL);
        // this is a dangling model, which isn't chained with any other
        // we use it to ensure expression and alias uniqueness
        final IQueryModel cursorModel = queryModelPool.next();
        int rewriteStatus = 0;
        if (model.isDistinct()) {
            rewriteStatus |= REWRITE_STATUS_USE_DISTINCT_MODEL;
        }
        final ObjList<QueryColumn> columns = model.getBottomUpColumns();
        final LowerCaseCharSequenceObjHashMap<ExpressionNode> groupingAliasExpressions;
        if (containsGroupingFunction(columns)) {
            groupingAliasExpressions = new LowerCaseCharSequenceObjHashMap<>();
            for (int i = 0, n = columns.size(); i < n; i++) {
                QueryColumn column = columns.getQuick(i);
                groupingAliasExpressions.put(column.getAlias(), deepClone(expressionNodePool, column.getAst()));
            }
        } else {
            groupingAliasExpressions = null;
        }
        final IQueryModel baseModel = model.getNestedModel();
        final boolean hasJoins = baseModel.getJoinModels().size() > 1;

        IQueryModel groupingSetsModel = model.hasGroupingSets() ? model : baseModel;
        boolean hasEmptyGroupingSet = false;
        if (groupingSetsModel.hasGroupingSets()) {
            ObjList<IntList> groupingSets = groupingSetsModel.getGroupingSets();
            for (int i = 0, n = groupingSets.size(); i < n; i++) {
                if (groupingSets.getQuick(i).size() == 0) {
                    hasEmptyGroupingSet = true;
                    break;
                }
            }
        }

        final boolean isWindowJoin = isWindowJoin(baseModel);
        if (isWindowJoin) {
            rewriteStatus |= REWRITE_STATUS_USE_WINDOW_JOIN_MODE;
        }
        final boolean isHorizonJoin = isHorizonJoin(baseModel);
        if (isHorizonJoin) {
            rewriteStatus |= REWRITE_STATUS_USE_HORIZON_JOIN_MODE;
        }
        // sample by clause should be promoted to all the models as well as validated
        final ExpressionNode sampleBy = baseModel.getSampleBy();
        if (sampleBy != null) {
            // move sample by to group by model
            groupByModel.moveSampleByFrom(baseModel);
        }

        boolean hasHorizonAggregation = baseModel.getGroupBy().size() > 0 || baseModel.hasGroupingSets();
        if (hasHorizonAggregation) {
            if (isWindowJoin) {
                final int groupByPosition = baseModel.getGroupBy().size() > 0
                        ? baseModel.getGroupBy().getQuick(0).position
                        : baseModel.getGroupByPosition();
                throw SqlException.$(groupByPosition, "GROUP BY cannot be used with WINDOW JOIN");
            }
            if (isHorizonJoin && baseModel.hasGroupingSets()) {
                // The HORIZON JOIN factories aggregate by the plain GROUP BY keys and have no
                // per-set maps, so they would silently drop every rolled-up row.
                throw SqlException.$(baseModel.getGroupByPosition(), "ROLLUP, CUBE and GROUPING SETS are not supported with HORIZON JOIN");
            }
            groupByModel.moveGroupByFrom(baseModel);
            // group by should be implemented even if there are no aggregate functions
            // HORIZON JOIN handles GROUP BY internally, so explicit GROUP BY is validation-only
            if (!isHorizonJoin) {
                rewriteStatus |= REWRITE_STATUS_USE_GROUP_BY_MODEL;
            }
        }

        // cursor model should have all columns that base model has to properly resolve duplicate names
        cursorModel.getAliasToColumnMap().putAll(baseModel.getAliasToColumnMap());

        // Pre-detect duplicate aggregates using hash-based detection.
        // Skip when SAMPLE BY FILL is set anywhere on the query, regardless of
        // whether sampleBy is still on baseModel (moved above) or rewriteSampleBy
        // already split it into fillStride + fillValues on baseModel. Both forms
        // require per-column FILL values to land on their own aggregate slot, so
        // dedup'ing count(x), count(x) into one inner aggregate would silently
        // drop a per-column FILL value in cases like FILL(NULL, 0). FILL(NONE)
        // does not propagate per-column values, so dedup stays safe there.
        boolean hasDuplicateAggregates = false;
        if (groupByModel.getSampleByFill().size() == 0 && !hasNonNoneRewrittenFill(baseModel)) {
            hasDuplicateAggregates = detectDuplicateAggregates(columns);
        }

        // take a look at the select list
        for (int i = 0, k = columns.size(); i < k; i++) {
            QueryColumn qc = columns.getQuick(i);
            final boolean isWindowExpr = qc.isWindowExpression();

            // fail-fast if this is an arithmetic expression where we expect window function
            if (isWindowExpr && qc.getAst().type != FUNCTION) {
                throw SqlException.$(qc.getAst().position, "Window function expected");
            }
            if (isWindowJoin || isHorizonJoin) {
                // Look for a window function anywhere in the column, not only at its root. A nested one,
                // as in row_number() OVER () + 1, routes the column to a window model that pre-empts the
                // join model. Next to or inside an aggregate, as in sum(x) - sum(x) OVER (), it takes the
                // aggregate path, and the join model gets it as a plain aggregate without its OVER clause.
                final int windowFnPos = isWindowExpr ? qc.getAst().position : findWindowFunctionPosition(qc.getAst());
                if (windowFnPos >= 0) {
                    throw SqlException.$(
                            windowFnPos,
                            isWindowJoin
                                    ? "WINDOW functions are not allowed in WINDOW JOIN queries"
                                    : "WINDOW functions are not allowed in HORIZON JOIN queries"
                    );
                }
            }

            if (qc.getAst().type == BIND_VARIABLE) {
                rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
            } else if (qc.getAst().type != LITERAL) {
                if (qc.getAst().type == FUNCTION) {
                    if (isWindowExpr) {
                        rewriteStatus |= REWRITE_STATUS_USE_WINDOW_MODEL;
                        continue;
                    } else if (functionParser.getFunctionFactoryCache().isGroupBy(qc.getAst().token)) {
                        hasHorizonAggregation = true;
                        if (!isWindowJoin && !isHorizonJoin) {
                            rewriteStatus |= REWRITE_STATUS_USE_GROUP_BY_MODEL;
                        }

                        // Suppress sum(c*K) -> sum(c)*K and sum(c+/-K) -> sum(c) +/- count(*)*K
                        // under SAMPLE BY FILL. The rewrite is only safe when no FILL value is
                        // applied to empty buckets: with FILL(VALUE=v), v lands on each of the
                        // (now split) inner aggregate slots and the outer arithmetic yields v*K
                        // (multiplicative) or v + v*K (additive) - not the user-visible v. Cover
                        // both forms of the input: sampleBy still on baseModel (the gate already
                        // covered that via groupByModel.sampleByFill, moved here by
                        // moveSampleByFrom) and rewriteSampleBy already converted it to
                        // fillStride + fillValues on baseModel.
                        if (groupByModel.getSampleByFill().size() > 0 || hasNonNoneRewrittenFill(baseModel)) {
                            continue;
                        }

                        // aggregates cannot yet reference the projection, they have to reference the columns from
                        // the underlying table(s) or sub-queries
                        ExpressionNode repl = rewriteAggregate(qc.getAst(), baseModel);
                        if (repl == qc.getAst()) { // no rewrite
                            // use pre-computed duplicate detection result
                            if (hasDuplicateAggregates) {
                                rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                            }
                            continue;
                        }

                        rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                        qc.of(qc.getAlias(), repl);
                    } else if (functionParser.getFunctionFactoryCache().isCursor(qc.getAst().token)) {
                        continue;
                    }
                }
                if (isWindowJoin || isHorizonJoin) {
                    rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                }

                if (checkForChildAggregates(qc.getAst())) {
                    hasHorizonAggregation = true;
                    if (!isWindowJoin && !isHorizonJoin) {
                        rewriteStatus |= REWRITE_STATUS_USE_GROUP_BY_MODEL;
                    }
                    rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                } else {
                    rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
                }
            }
        }

        // Re-expose baseModel.fillValues on groupByModel.sampleByFill so the later
        // assembleGroupByFunctions call in generateSelectGroupBy can validate each
        // aggregate's getSampleByFlags() against the fill mode (the array_agg fix
        // for "FILL(value) silently returns NULL for unsupported aggregates").
        // sampleByFill (not fillValues) keeps toSink output stable: with sampleBy
        // cleared, QueryModel.toSink skips the fill(...) branch entirely.
        // Skip the re-expose when every token is NONE: validation for NONE is a
        // no-op (every getSampleByFlags() includes SAMPLE_BY_FILL_NONE).
        // The dedup and arithmetic-rewrite gates above already consulted
        // hasNonNoneRewrittenFill(baseModel) directly, so this re-expose does not
        // double up on those decisions; it is purely a hand-off to GroupByUtils.
        if (sampleBy == null && hasNonNoneRewrittenFill(baseModel)) {
            groupByModel.setSampleByFill(baseModel.getFillValues());
        }

        // group-by generator can cope with virtual columns, it does not require virtual model to be its base
        // however, sample-by single-threaded implementation still relies on the innerVirtualModel, hence the fork
        boolean forceNotUseInnerModel = false;
        if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0 && sampleBy == null
                || ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_JOIN_MODE) != 0)
                || ((rewriteStatus & REWRITE_STATUS_USE_HORIZON_JOIN_MODE) != 0)) {
            rewriteStatus &= ~REWRITE_STATUS_USE_INNER_MODEL;
            forceNotUseInnerModel = true;
        }

        rewriteStatus |= REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE;
        // if there are explicit group by columns then nothing else should go to group by model
        // select columns should either match group by columns exactly or go to outer virtual model
        final ObjList<ExpressionNode> groupBy = groupByModel.getGroupBy();
        final boolean hasGroupByClause = groupBy.size() > 0 || groupByModel.hasGroupingSets();
        // For HORIZON JOIN, GROUP BY is validation-only (no-op); skip GROUP BY column processing
        // since HORIZON JOIN handles aggregation internally
        final boolean explicitGroupBy = hasGroupByClause && !isHorizonJoin;

        if (explicitGroupBy) {
            // Outer model is not needed only if select clause is the same as group by plus aggregate function calls
            for (int i = 0, n = groupBy.size(); i < n; i++) {
                ExpressionNode node = groupBy.getQuick(i);
                CharSequence alias = null;
                int originalNodePosition = -1;
                boolean isGroupByPosition = false;

                // group by select clause alias
                if (node.type == LITERAL) {
                    // If literal is select clause alias then use its AST //sym1 -> ccy x -> a
                    // NOTE: this is merely a shortcut and doesn't mean that alias exists at group by stage !
                    // while
                    //   select a as d from t group by d;
                    // works, the following does not
                    //   select a as d from t group by d + d;
                    QueryColumn qc = model.getAliasToColumnMap().get(node.token);
                    if (qc != null && (qc.getAst().type != LITERAL || !Chars.equals(node.token, qc.getAst().token))) {
                        originalNodePosition = node.position;
                        isGroupByPosition = true;
                        node = cloneProjectionAstForGroupBy(qc);
                        alias = qc.getAlias();
                    }
                } else if (node.type == CONSTANT) { // group by column index
                    try {
                        int columnIdx = Numbers.parseInt(node.token);
                        // group by column index is 1-based
                        if (columnIdx < 1 || columnIdx > columns.size()) {
                            throw SqlException.$(node.position, "GROUP BY position ").put(columnIdx).put(" is not in select list");
                        }
                        columnIdx--;

                        QueryColumn qc = columns.getQuick(columnIdx);

                        originalNodePosition = node.position;
                        isGroupByPosition = true;
                        node = cloneProjectionAstForGroupBy(qc);
                        alias = qc.getAlias();
                    } catch (NumericException e) {
                        // ignore
                    }
                }

                if (node.type == LITERAL && Chars.endsWith(node.token, '*')) {
                    throw SqlException.$(node.position, "'*' is not allowed in GROUP BY");
                }

                // this loop is processing group-by columns that can only reference
                // the columns from the underlying table(s). They cannot reference the projection itself
                addMissingTablePrefixesForGroupByQueries(node, baseModel, innerVirtualModel);
                if (isGroupByPosition && groupByModel.hasGroupingSets()) {
                    // Grouping-set membership indexes refer to this list, so keep the resolved ordinal expression.
                    ExpressionNode resolvedNode = deepClone(expressionNodePool, node);
                    if (originalNodePosition > -1) {
                        resolvedNode.position = originalNodePosition;
                    }
                    groupBy.setQuick(i, resolvedNode);
                }
                // ignore duplicates in group by
                final int existingKeyIndex = findColumnIdxByAst(groupByNodes, node);
                if (existingKeyIndex >= 0) {
                    if (groupByModel.hasGroupingSets()) {
                        // Keep set membership attached to the surviving key and
                        // shift later indexes with the GROUP BY list.
                        ObjList<IntList> groupingSets = groupByModel.getGroupingSets();
                        for (int s = 0, sn = groupingSets.size(); s < sn; s++) {
                            IntList set = groupingSets.getQuick(s);
                            for (int j = 0, jn = set.size(); j < jn; j++) {
                                int keyIndex = set.getQuick(j);
                                if (keyIndex == i) {
                                    set.setQuick(j, existingKeyIndex);
                                } else if (keyIndex > i) {
                                    set.setQuick(j, keyIndex - 1);
                                }
                            }
                        }
                    }
                    groupBy.remove(i--);
                    n--;
                    continue;
                }

                validateGroupByExpression(node, originalNodePosition);

                if (node.type == LITERAL) {
                    if (alias == null) {
                        alias = createColumnAlias(node, groupByModel);
                    } else {
                        alias = createColumnAlias(alias, innerVirtualModel, true);
                    }
                    QueryColumn groupByColumn = createGroupByColumn(
                            alias,
                            node,
                            baseModel,
                            translatingModel,
                            innerVirtualModel,
                            groupByModel
                    );

                    groupByNodes.add(node);
                    groupByAliases.add(groupByColumn.getAlias());
                }
                // If there's at least one other group by column then we can ignore constant expressions,
                // otherwise we've to include not to affect the outcome, e.g.
                // if table t is empty then
                // select count(*) from t  returns 0  but
                // select count(*) from t group by 12+3 returns empty result
                // if we removed 12+3 then we'd affect result
                // A grouping-set prefix also retains its constant key in every
                // set, including when all other keys roll up.
                else if (groupByModel.hasGroupingSets() || !(isEffectivelyConstantExpression(node) && n > 1)) {
                    alias = createColumnAlias(alias != null ? alias : node.token, groupByModel, true);
                    final QueryColumn qc = queryColumnPool.next().of(alias, node);
                    groupByModel.addBottomUpColumn(qc);
                    groupByNodes.add(deepClone(expressionNodePool, node));
                    groupByAliases.add(qc.getAlias());
                    emitLiterals(qc.getAst(), translatingModel, innerVirtualModel, baseModel, false, false, false);
                } else {
                    // The constant is redundant when at least one other group by column will remain.
                    // Drop it from the group by list so that downstream validation and the
                    // tempBoolList/nonAggSelectCount accounting only see entries that the inner
                    // model actually keys on.
                    groupBy.remove(i--);
                    n--;
                }
            }
            if (groupByModel.hasGroupingSets()) {
                // The loop above adds one alias per surviving key, in key order.
                assert groupByAliases.size() == groupBy.size();
                groupByModel.getGroupingKeyAliases().clear();
                groupByModel.getGroupingKeyAliases().addAll(groupByAliases);
            }
        }

        // Validate HORIZON JOIN GROUP BY clause matches non-aggregate SELECT columns.
        // This must run before SELECT column rewriting, which replaces aggregate functions
        // and GROUP BY column references with aliases, making the original AST unrecognizable.
        if (isHorizonJoin && hasGroupByClause) {
            validateHorizonJoinGroupBy(columns, groupBy);
        }

        tempBoolList.setAll(groupBy.size(), false);
        nonAggSelectCount.set(0);

        // create virtual columns from select list
        for (int i = 0, k = columns.size(); i < k; i++) {
            QueryColumn qc = columns.getQuick(i);
            // Detect window functions mixed with aggregation that have no valid plan.
            // A window function nested inside an aggregate (e.g. max(avg(x) OVER ())) is
            // lowered into an inner window model and handled by the rewrite pipeline.
            // A window function sitting outside any aggregate alongside a GROUP BY or
            // a sibling aggregate (e.g. avg(x) - avg(x) OVER ()) has no such plan and
            // previously bypassed the top-level REWRITE_STATUS check, silently producing
            // wrong results. Walk the AST, skipping aggregate subtrees, and reject the
            // query when such a window function appears.
            //
            // Skip top-level window columns: a column whose AST is itself a window
            // expression sets REWRITE_STATUS_USE_WINDOW_MODEL and is caught by the
            // REWRITE_STATUS_USE_WINDOW_MODEL + REWRITE_STATUS_USE_GROUP_BY_MODEL check
            // below.
            if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0 && !qc.isWindowExpression()) {
                int windowFnPos = findWindowFunctionOutsideAggregatePos(qc.getAst());
                if (windowFnPos >= 0) {
                    throw SqlException.$(windowFnPos, "Window function is not allowed in context of aggregation. Use sub-query.");
                }
                int aggOverWindowPos = findInvalidAggregateOverWindowPos(qc.getAst());
                if (aggOverWindowPos >= 0) {
                    throw SqlException.$(aggOverWindowPos, "Aggregate over window function cannot be combined with other terms. Use a sub-query.");
                }
            }
            IQueryModel translatingModel0 = isWindowJoin ? windowJoinModel : (isHorizonJoin ? horizonJoinModel : translatingModel);
            switch (qc.getAst().type) {
                case LITERAL:
                    if (Chars.endsWith(qc.getAst().token, '*')) {
                        // in general sense we need to create new column in case
                        // there is change of alias, for example we may have something as simple as
                        // select a.f, b.f from ....
                        createSelectColumnsForWildcard(
                                qc,
                                hasJoins,
                                (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0,
                                hasEmptyGroupingSet,
                                baseModel,
                                translatingModel0,
                                innerVirtualModel,
                                windowModel,
                                groupByModel,
                                outerVirtualModel,
                                distinctModel
                        );
                    } else {
                        if (explicitGroupBy) {
                            nonAggSelectCount.incrementAndGet();
                            addMissingTablePrefixesForGroupByQueries(qc.getAst(), baseModel, innerVirtualModel);
                            int matchingColIdx = findColumnIdxByAst(groupByNodes, qc.getAst());
                            if (matchingColIdx == -1) {
                                throw SqlException.$(qc.getAst().position, "column must appear in GROUP BY clause or aggregate function");
                            }

                            boolean sameAlias = createSelectColumn(
                                    qc.getAlias(),
                                    qc.isIncludeIntoWildcard(),
                                    qc.isGenerated(),
                                    groupByAliases.get(matchingColIdx),
                                    groupByModel,
                                    outerVirtualModel,
                                    (rewriteStatus & REWRITE_STATUS_USE_DISTINCT_MODEL) != 0 ? distinctModel : null
                            );
                            if (sameAlias && i == matchingColIdx) {
                                tempBoolList.set(matchingColIdx, true);
                            } else {
                                rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                            }
                        }
                        if (!explicitGroupBy) {
                            // check what this column would reference to establish the priority
                            // TODO: currently we don't support referencing columns from the same projection
                            //  when there are aggregate functions. Even if we wanted to support this, the
                            //  current implementation has issues: if this column appears after other expression
                            //  columns, those expressions have already been added to groupByModel and
                            //  innerVirtualModel. The groupByModel would either fail to find the column at
                            //  runtime, or the expression would be executed multiple times. To properly support
                            //  this, we would need to analyze all columns upfront to determine if any reference
                            //  the same model's columns, then introduce an innerValueModel to handle this case.
                            //  This would change the processing logic for all columns.
                            if (
                                    (!forceNotUseInnerModel && columnNotExistsInJoinModels(baseModel, qc.getAst().token) &&
                                            innerVirtualModel.getAliasToColumnMap().contains(qc.getAst().token))
                            ) {
                                // column is referencing another column or function on the same projection
                                // we must not add it to the translating model. This model is inserted between
                                // the base table and the virtual model, and will not be able to resolve the reference (we
                                // are not referencing the base table)
                                addFunction(
                                        qc,
                                        baseModel,
                                        translatingModel0,
                                        innerVirtualModel,
                                        windowModel,
                                        groupByModel,
                                        outerVirtualModel,
                                        distinctModel
                                );
                                rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
                                rewriteStatus |= REWRITE_STATUS_FORCE_INNER_MODEL;
                            } else {
                                createSelectColumn(
                                        qc.getAlias(),
                                        qc.getAst(),
                                        (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0,
                                        qc.isIncludeIntoWildcard(),
                                        qc.isGenerated(),
                                        baseModel,
                                        translatingModel0,
                                        innerVirtualModel,
                                        windowModel,
                                        groupByModel,
                                        outerVirtualModel,
                                        (rewriteStatus & REWRITE_STATUS_USE_DISTINCT_MODEL) != 0 ? distinctModel : null
                                );
                            }
                        }
                    }
                    break;
                case BIND_VARIABLE:
                    // A bind variable is constant per query, so it has no place
                    // in the inner GROUP BY model's key set. Lift it to the
                    // outer projection both when the user wrote GROUP BY
                    // explicitly and when an aggregate elsewhere in the SELECT
                    // forces a GROUP BY model implicitly.
                    // WINDOW JOIN and HORIZON JOIN take the same path: they have
                    // no inner virtual model, and one added for the bind variable
                    // would sit between the join model and the join, hiding the
                    // columns the join model reads.
                    if (explicitGroupBy || (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0 || isWindowJoin || isHorizonJoin) {
                        rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
                        rewriteStatus &= ~REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE;
                        outerVirtualModel.addBottomUpColumn(qc);
                        distinctModel.addBottomUpColumn(qc);
                    } else {
                        // todo: bind variable might be referenced by another function on the same projection
                        addFunction(
                                qc,
                                baseModel,
                                translatingModel0,
                                innerVirtualModel,
                                windowModel,
                                groupByModel,
                                outerVirtualModel,
                                distinctModel
                        );
                        rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
                    }
                    break;
                case FUNCTION:
                    qc = rewriteSelect0HandleFunction(
                            sqlExecutionContext,
                            sqlParserCallback,
                            qc,
                            model,
                            windowModel,
                            outerVirtualModel,
                            distinctModel,
                            translatingModel0,
                            innerVirtualModel,
                            baseModel,
                            (rewriteStatus & REWRITE_STATUS_USE_OUTER_MODEL) != 0,
                            groupByModel,
                            groupingAliasExpressions,
                            sampleBy,
                            cursorModel,
                            windowJoinModel,
                            horizonJoinModel,
                            isWindowJoin,
                            isHorizonJoin
                    );
                    if (qc == null) continue;
                    // fall through and do the same thing as for OPERATIONS (default)
                default:
                    rewriteStatus = rewriteSelect0HandleOperation(
                            sqlExecutionContext,
                            sqlParserCallback,
                            qc,
                            explicitGroupBy,
                            nonAggSelectCount,
                            rewriteStatus,
                            outerVirtualModel,
                            distinctModel,
                            groupByModel,
                            baseModel,
                            innerVirtualModel,
                            i,
                            cursorModel,
                            translatingModel0,
                            windowJoinModel,
                            horizonJoinModel,
                            sampleBy,
                            windowModel,
                            isWindowJoin,
                            isHorizonJoin,
                            groupingAliasExpressions
                    );
                    break;
            }
        }

        if (explicitGroupBy && (rewriteStatus & REWRITE_STATUS_USE_DISTINCT_MODEL) == 0
                && (nonAggSelectCount.get() != groupBy.size() || tempBoolList.getTrueCount() != groupBy.size())) {
            rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
        }

        // fail if we have both window and group-by models
        if ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_MODEL) != 0 && (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0) {
            throw SqlException.$(0, "Window function is not allowed in context of aggregation. Use sub-query.");
        }

        boolean forceTranslatingModel = false;
        if ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_MODEL) != 0) {
            // We need one more pass for window model to emit potentially missing columns.
            // For example, 'SELECT row_number() over (partition by col_c order by col_c), col_a, col_b FROM tab'
            // needs col_c to be emitted.
            for (int i = 0, k = columns.size(); i < k; i++) {
                QueryColumn qc = columns.getQuick(i);
                final boolean window = qc.isWindowExpression();

                if (window & qc.getAst().type == FUNCTION) {
                    final WindowExpression ac = (WindowExpression) qc;
                    int innerColumnsPre = innerVirtualModel.getBottomUpColumns().size();

                    replaceLiteralList(innerVirtualModel, translatingModel, baseModel, ac.getPartitionBy());
                    replaceLiteralList(innerVirtualModel, translatingModel, baseModel, ac.getOrderBy());
                    rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
                    int innerColumnsPost = innerVirtualModel.getBottomUpColumns().size();
                    forceTranslatingModel |= innerColumnsPre != innerColumnsPost;
                }
            }
        }

        // check if innerVirtualModel is trivial, e.g, it does not contain any arithmetic
        // we must not "cancel" the inner model if inner virtual model columns reference
        // their own projection
        if ((rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) != 0 && (rewriteStatus & REWRITE_STATUS_FORCE_INNER_MODEL) == 0) {
            rewriteStatus &= ~REWRITE_STATUS_USE_INNER_MODEL;
            final ObjList<QueryColumn> innerColumns = innerVirtualModel.getBottomUpColumns();
            for (int i = 0, k = innerColumns.size(); i < k; i++) {
                QueryColumn qc = innerColumns.getQuick(i);
                if (qc.getAst().type != LITERAL) {
                    rewriteStatus |= REWRITE_STATUS_USE_INNER_MODEL;
                    break;
                }
            }
        }

        // The window model reads the translating model when the inner virtual model is cancelled, so a window
        // literal that names a column by an inner virtual model alias must use the translating model name.
        // A kept inner virtual model exposes both names, and the literal keeps the alias: renaming it would
        // order the window by another copy of the timestamp than the one the code generator designates,
        // which forces a sort and rejects a RANGE frame.
        if ((rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) == 0) {
            for (int i = 0, n = innerAliasWindowLiterals.size(); i < n; i++) {
                innerAliasWindowLiterals.getQuick(i).token = innerAliasWindowLiteralNames.getQuick(i);
            }
        }
        innerAliasWindowLiteralNames.clear();
        innerAliasWindowLiterals.clear();

        // When innerVirtualModel is not used but we have innerWindowModels,
        // copy renamed aliases from innerVirtualModel to translatingModel.
        // This ensures window function arguments (which may use renamed aliases like "b1")
        // can be resolved directly from translatingModel.
        if (innerWindowModels.size() > 0 && (rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) == 0) {
            ObjList<QueryColumn> innerCols = innerVirtualModel.getBottomUpColumns();
            LowerCaseCharSequenceObjHashMap<QueryColumn> translatingAliasMap = translatingModel.getAliasToColumnMap();
            for (int i = 0, n = innerCols.size(); i < n; i++) {
                QueryColumn col = innerCols.getQuick(i);
                CharSequence alias = col.getAlias();
                CharSequence token = col.getAst().token;
                // Only copy renamed table columns (where alias differs from token).
                // Skip if: alias already exists in translatingModel, OR token is an alias
                // for a DIFFERENT column (which means this is a projection alias like "a b"
                // where "a" is an alias for column "x", not a table column reference).
                // Allow if token is an alias for itself (e.g., table column "b" with alias "b").
                boolean tokenIsAliasForDifferentColumn = false;
                if (!translatingAliasMap.excludes(token)) {
                    QueryColumn existing = translatingAliasMap.get(token);
                    // If the existing column's AST token differs from 'token', then 'token'
                    // is an alias for a different column, not a table column reference.
                    tokenIsAliasForDifferentColumn = !Chars.equalsIgnoreCase(existing.getAst().token, token);
                }
                if (!Chars.equalsIgnoreCase(alias, token)
                        && translatingAliasMap.excludes(alias)
                        && !tokenIsAliasForDifferentColumn) {
                    translatingModel.addBottomUpColumn(queryColumnPool.next().of(alias, col.getAst()));
                }
            }
        }

        boolean hasLateralCountCarrier = false;
        boolean isLateralCountCarrierOnTranslatingModel = false;
        if (model.isLateralCountCoalesceRequired()) {
            IQueryModel activeTranslatingModel = isWindowJoin
                    ? windowJoinModel
                    : (isHorizonJoin ? horizonJoinModel : translatingModel);
            resolveLateralCountTemplates(model, activeTranslatingModel, innerVirtualModel, baseModel);
            hoistLateralCountWhereClause(
                    baseModel,
                    activeTranslatingModel,
                    innerVirtualModel,
                    lateralCountModel
            );
            hasLateralCountCarrier = materializeLateralCountCarrier(
                    activeTranslatingModel,
                    lateralCountModel,
                    model.getLateralCountCoalesceGuard()
            );
            isLateralCountCarrierOnTranslatingModel = activeTranslatingModel == translatingModel
                    && hasLateralCountCarrier;
            if (isLateralCountCarrierOnTranslatingModel) {
                forceTranslatingModel = true;
            }
        }

        boolean translationIsRedundant = checkIfTranslatingModelIsRedundant(
                (rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) != 0,
                (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0,
                (rewriteStatus & REWRITE_STATUS_USE_WINDOW_MODEL) != 0,
                (rewriteStatus & REWRITE_STATUS_USE_WINDOW_JOIN_MODE) != 0,
                (rewriteStatus & REWRITE_STATUS_USE_HORIZON_JOIN_MODE) != 0,
                forceTranslatingModel,
                true,
                translatingModel
        );

        // If it wasn't redundant, we might be able to make it redundant.
        // Taking the query:
        // select a, b, c as z, count(*) as views from x where a = 1 group by a,b,z
        // A translation model is generated like  (select-choose a, b, c z from x)
        // A group by model is generated like     (select-group-by a, b, z, count views)
        // Since the select-choose node's purpose is just to alias the column c, this can be lifted into the parent node in this case, the group by node.
        // This makes the final query like        (select-group-by a, b, c z, count views from (select-choose a, b, c from x))
        // The translation model is now vestigial and can be elided.
        if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0 && sampleBy == null && !translationIsRedundant && !model.containsJoin() && SqlUtil.isPlainSelect(model.getNestedModel())) {
            ObjList<QueryColumn> translationColumns = translatingModel.getColumns();
            boolean appearsInFuncArgs = false;
            for (int i = 0, n = translationColumns.size(); i < n; i++) {
                QueryColumn col = translationColumns.getQuick(i);
                if (!Chars.equalsIgnoreCase(col.getAst().token, col.getAlias())) {
                    appearsInFuncArgs |= aliasAppearsInFuncArgs(groupByModel, col.getAlias(), sqlNodeStack);
                }
            }
            if (!appearsInFuncArgs) {
                groupByModel.mergePartially(translatingModel, queryColumnPool);
                translationIsRedundant = checkIfTranslatingModelIsRedundant(
                        (rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) != 0,
                        true,
                        false,
                        false,
                        false,
                        false,
                        false,
                        translatingModel
                );
            }
        }

        if (sampleBy != null && baseModel.getTimestamp() != null) {
            CharSequence timestamp = baseModel.getTimestamp().token;
            // does model already select timestamp column?
            if (innerVirtualModel.getColumnNameToAliasMap().excludes(timestamp)) {
                // An ambiguous name resolves only when qualified with the master's alias,
                // and the translating model then renames it, so it is no longer redundant.
                if (translationIsRedundant && isAmbiguousJoinColumn(baseModel, timestamp)) {
                    translationIsRedundant = false;
                }
                // no, do we rename columns? does model select timestamp under a new name?
                if (translationIsRedundant) {
                    // columns were not renamed
                    addTimestampToProjection(
                            baseModel.getTimestamp().token,
                            baseModel.getTimestamp(),
                            baseModel,
                            translatingModel,
                            innerVirtualModel,
                            windowModel
                    );
                } else {
                    // columns were renamed,
                    if (translatingModel.getColumnNameToAliasMap().excludes(timestamp)) {
                        // make alias name
                        final CharacterStoreEntry e = characterStore.newEntry();
                        e.put(baseModel.getName()).put('.').put(timestamp);
                        final CharSequence prefixedTimestampName = e.toImmutable();
                        if (translatingModel.getColumnNameToAliasMap().excludes(prefixedTimestampName)) {
                            final boolean isTimestampAmbiguous = isAmbiguousJoinColumn(baseModel, timestamp);
                            if (isTimestampAmbiguous) {
                                // add prefixed column since the name is ambiguous
                                addTimestampToProjection(
                                        prefixedTimestampName,
                                        nextLiteral(prefixedTimestampName),
                                        baseModel,
                                        translatingModel,
                                        innerVirtualModel,
                                        windowModel
                                );
                            } else {
                                addTimestampToProjection(
                                        baseModel.getTimestamp().token,
                                        baseModel.getTimestamp(),
                                        baseModel,
                                        translatingModel,
                                        innerVirtualModel,
                                        windowModel
                                );
                            }
                            if (baseModel.getJoinModels().size() > 1) {
                                // The SAMPLE BY model reads only its aggregate arguments from the
                                // translating model, so top-down column pruning would drop the
                                // timestamp, and with it the master's timestamp from the join.
                                // A declared timestamp keeps both in the projection. It declares no
                                // order: code generation takes the designated timestamp from the join,
                                // which has none when the join does not keep the master's order, as
                                // with a RIGHT, FULL or SPLICE join.
                                translatingModel.setTimestamp(nextLiteral(isTimestampAmbiguous ? prefixedTimestampName : timestamp));
                                translatingModel.getTimestamp().isTimestampOrderInherited = true;
                            }
                        }
                    }
                }
            }
        }

        boolean isLateralOuterForce = false;
        if (model.isLateralCountCoalesceRequired()) {
            if (hasLateralCountCarrier) {
                isLateralOuterForce = (rewriteStatus & REWRITE_STATUS_USE_OUTER_MODEL) == 0;
                rewriteStatus |= REWRITE_STATUS_USE_OUTER_MODEL;
            }
            model.setLateralCountCoalesceRequired(false);
        }

        IQueryModel root;
        IQueryModel limitSource;

        if (translationIsRedundant) {
            root = baseModel;
            limitSource = model;
        } else {
            root = translatingModel;
            limitSource = translatingModel;
            translatingModel.setNestedModel(baseModel);

            // Translating model has limits to ensure clean factory separation
            // during code generation. However, in some cases limit could also
            // be implemented by nested model. Nested model must not implement limit
            // when parent model is order by or join.
            // The only exception is when order by is by designated timestamp because
            // it'll be implemented as forward or backward scan (no sorting required).
            pushDownLimitAdvice(model, baseModel, (rewriteStatus & LIMIT_PUSH_DOWN_ROW_COUNT_BLOCKERS) != 0);

            translatingModel.moveLimitFrom(model);
            translatingModel.moveJoinAliasFrom(model);
            translatingModel.setSelectTranslation(true);
            translatingModel.copyHints(model.getHints());
        }

        if (isLateralCountCarrierOnTranslatingModel) {
            lateralCountModel.setNestedModel(root);
            lateralCountModel.moveLimitFrom(limitSource);
            lateralCountModel.moveJoinAliasFrom(limitSource);
            lateralCountModel.copyHints(model.getHints());
            root = lateralCountModel;
            limitSource = lateralCountModel;
        }

        if ((rewriteStatus & REWRITE_STATUS_USE_INNER_MODEL) != 0) {
            innerVirtualModel.setNestedModel(root);
            innerVirtualModel.moveLimitFrom(limitSource);
            innerVirtualModel.moveJoinAliasFrom(limitSource);
            innerVirtualModel.copyHints(model.getHints());

            // Set limit hint if applicable.
            pushDownLimitAdvice(innerVirtualModel, root, (rewriteStatus & LIMIT_PUSH_DOWN_ROW_COUNT_BLOCKERS) != 0);

            root = innerVirtualModel;
            limitSource = innerVirtualModel;
        }

        // Add pass-through columns to innerWindowModels for non-window columns from windowModel.
        // This ensures that when propagateTopDownColumns runs, non-window columns (like "x as a")
        // can be resolved through the inner window model chain down to the translating model.
        if (innerWindowModels.size() > 0) {
            ObjList<QueryColumn> windowCols = windowModel.getBottomUpColumns();
            for (int i = 0, n = windowCols.size(); i < n; i++) {
                QueryColumn col = windowCols.getQuick(i);
                if (!col.isWindowExpression()) {
                    // Add this non-window column to each inner window model as pass-through
                    for (int j = 0, m = innerWindowModels.size(); j < m; j++) {
                        IQueryModel innerWm = innerWindowModels.getQuick(j);
                        if (innerWm.getAliasToColumnMap().excludes(col.getAlias())) {
                            innerWm.addBottomUpColumn(col);
                        }
                    }
                }
            }

            // Propagate columns from earlier inner window models to later ones,
            // but ONLY columns that are actually referenced by the outer window model.
            // This avoids adding unnecessary pass-through columns.
            if (innerWindowModels.size() > 1) {
                // Collect all column aliases referenced by windowModel's window functions
                // (including PARTITION BY, ORDER BY, and frame bound expressions)
                referencedAliasesSet.clear();
                for (int i = 0, n = windowCols.size(); i < n; i++) {
                    QueryColumn col = windowCols.getQuick(i);
                    if (col.isWindowExpression()) {
                        collectReferencedAliasesFromColumn(col, referencedAliasesSet);
                    }
                }

                // Only propagate columns that are actually needed by the outer model
                for (int i = 1, n = innerWindowModels.size(); i < n; i++) {
                    IQueryModel laterModel = innerWindowModels.getQuick(i);
                    for (int j = 0; j < i; j++) {
                        IQueryModel earlierModel = innerWindowModels.getQuick(j);
                        ObjList<QueryColumn> earlierCols = earlierModel.getBottomUpColumns();
                        for (int k = 0, m = earlierCols.size(); k < m; k++) {
                            QueryColumn col = earlierCols.getQuick(k);
                            CharSequence alias = col.getAlias();
                            // Only add pass-through if the alias is referenced by outer model
                            // and not already present in the later model
                            if (referencedAliasesSet.contains(alias) &&
                                    laterModel.getAliasToColumnMap().excludes(alias)) {
                                laterModel.addBottomUpColumn(nextColumn(alias));
                            }
                        }
                    }
                }
            }
        }

        // With an aggregate wrapping a nested window, the inner window model sits
        // between groupByModel and translatingModel, so groupByModel can only see
        // its GROUP BY keys and aggregate-arg literals if they pass through the
        // inner chain.
        if (innerWindowModels.size() > 0 && (rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0) {
            final int nInner = innerWindowModels.size();
            ObjList<QueryColumn> groupByCols = groupByModel.getBottomUpColumns();
            for (int i = 0, n = groupByCols.size(); i < n; i++) {
                QueryColumn col = groupByCols.getQuick(i);
                ExpressionNode ast = col.getAst();
                if (ast.type == LITERAL) {
                    for (int j = 0; j < nInner; j++) {
                        IQueryModel innerWm = innerWindowModels.getQuick(j);
                        if (innerWm.getAliasToColumnMap().excludes(col.getAlias())) {
                            innerWm.addBottomUpColumn(nextColumn(col.getAlias()));
                        }
                    }
                } else {
                    // Covers both aggregates wrapping nested windows (sum(avg(x) OVER ...))
                    // and non-aggregate GROUP BY expressions (GROUP BY upper(cat)). In both
                    // cases the inner window model needs the underlying literal references,
                    // not the outer column's alias, so walk the AST.
                    addLiteralPassThroughToInnerWindowModels(ast, innerWindowModels, nInner);
                }
            }

            // A later inner window model's OVER clause may reference literals that
            // deeper models don't yet expose; forward them through the chain.
            if (nInner > 1) {
                for (int i = 1; i < nInner; i++) {
                    IQueryModel laterModel = innerWindowModels.getQuick(i);
                    ObjList<QueryColumn> laterCols = laterModel.getBottomUpColumns();
                    for (int k = 0, m = laterCols.size(); k < m; k++) {
                        QueryColumn laterCol = laterCols.getQuick(k);
                        if (laterCol instanceof WindowExpression wc) {
                            addLiteralPassThroughToInnerWindowModels(wc.getAst(), innerWindowModels, i);
                            ObjList<ExpressionNode> partitionBy = wc.getPartitionBy();
                            for (int p = 0, pN = partitionBy.size(); p < pN; p++) {
                                addLiteralPassThroughToInnerWindowModels(partitionBy.getQuick(p), innerWindowModels, i);
                            }
                            ObjList<ExpressionNode> orderBy = wc.getOrderBy();
                            for (int p = 0, pN = orderBy.size(); p < pN; p++) {
                                addLiteralPassThroughToInnerWindowModels(orderBy.getQuick(p), innerWindowModels, i);
                            }
                            addLiteralPassThroughToInnerWindowModels(wc.getRowsLoExpr(), innerWindowModels, i);
                            addLiteralPassThroughToInnerWindowModels(wc.getRowsHiExpr(), innerWindowModels, i);
                        }
                    }
                }
            }
        }

        // Chain any inner window models (for nested window functions in either window or group-by expressions)
        // Process in forward order: models are added deepest-first during recursion,
        // so forward iteration chains deepest to base first, then progressively outer models
        if (innerWindowModels.size() > 0) {
            for (int i = 0, n = innerWindowModels.size(); i < n; i++) {
                IQueryModel innerWm = innerWindowModels.getQuick(i);
                innerWm.setNestedModel(root);
                innerWm.copyHints(model.getHints());
                root = innerWm;
            }
        }

        if ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_MODEL) != 0) {
            windowModel.setNestedModel(root);
            windowModel.moveLimitFrom(limitSource);
            windowModel.moveJoinAliasFrom(limitSource);
            windowModel.copyHints(model.getHints());
            root = windowModel;
            limitSource = windowModel;
        } else if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) != 0) {
            groupByModel.setNestedModel(root);
            groupByModel.moveLimitFrom(limitSource);
            groupByModel.moveJoinAliasFrom(limitSource);
            groupByModel.copyHints(model.getHints());
            root = groupByModel;
            limitSource = groupByModel;
        } else if ((rewriteStatus & REWRITE_STATUS_USE_WINDOW_JOIN_MODE) != 0) {
            final ObjList<IQueryModel> jms = root.getJoinModels();
            for (int i = 1, n = jms.size(); i < n; i++) {
                IQueryModel jm = jms.getQuick(i);
                if (jm.getJoinType() == IQueryModel.JOIN_WINDOW) {
                    jm.getWindowJoinContext().setParentModel(windowJoinModel);
                }
            }
            // Window join model takes over the role of translation model
            assert translationIsRedundant : "Window join must not have translation model";
            windowJoinModel.setNestedModel(root);
            windowJoinModel.moveLimitFrom(limitSource);
            windowJoinModel.moveJoinAliasFrom(limitSource);
            windowJoinModel.copyHints(model.getHints());
            root = windowJoinModel;
            limitSource = windowJoinModel;
        } else if ((rewriteStatus & REWRITE_STATUS_USE_HORIZON_JOIN_MODE) != 0) {
            // Classify before top-down pruning: a parent can discard every aggregate without
            // changing an aggregate sub-query into a row-preserving projection.
            horizonJoinModel.getHorizonJoinContext().setProjection(!hasHorizonAggregation);
            if (hasHorizonAggregation) {
                retainHorizonGroupingColumns(horizonJoinModel, outerVirtualModel);
            }
            // Set parent model on HorizonJoinContext for the code generator to access GROUP BY columns
            // The synthetic offset model with MODE_RANGE/MODE_LIST is in baseModel's join models
            // Note: The synthetic offset model has JOIN_CROSS type, not JOIN_HORIZON
            // We identify it by having a non-NONE HorizonJoinContext mode
            final ObjList<IQueryModel> jms = baseModel.getJoinModels();
            for (int i = 0, n = jms.size(); i < n; i++) {
                IQueryModel jm = jms.getQuick(i);
                HorizonJoinContext ctx = jm.getHorizonJoinContext();
                if (ctx.getMode() != HorizonJoinContext.MODE_NONE) {
                    ctx.setParentModel(horizonJoinModel);
                    ctx.setProjection(!hasHorizonAggregation);
                }
            }
            // Horizon join model wraps root so columns propagate to nested join models
            horizonJoinModel.setNestedModel(root);
            horizonJoinModel.moveLimitFrom(limitSource);
            horizonJoinModel.moveJoinAliasFrom(limitSource);
            horizonJoinModel.copyHints(model.getHints());
            root = horizonJoinModel;
            limitSource = horizonJoinModel;
        }

        if (hasLateralCountCarrier && !isLateralCountCarrierOnTranslatingModel) {
            lateralCountModel.setNestedModel(root);
            lateralCountModel.moveLimitFrom(limitSource);
            lateralCountModel.moveJoinAliasFrom(limitSource);
            lateralCountModel.copyHints(model.getHints());
            root = lateralCountModel;
            limitSource = lateralCountModel;
        }

        if ((rewriteStatus & REWRITE_STATUS_USE_OUTER_MODEL) != 0) {
            if (isLateralOuterForce && (rewriteStatus & REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE) != 0) {
                outerVirtualModel.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
            }
            outerVirtualModel.setNestedModel(root);
            outerVirtualModel.moveLimitFrom(limitSource);
            outerVirtualModel.moveJoinAliasFrom(limitSource);
            outerVirtualModel.copyHints(model.getHints());
            root = outerVirtualModel;
        } else if (root != outerVirtualModel && root.getBottomUpColumns().size() < outerVirtualModel.getBottomUpColumns().size()) {
            outerVirtualModel.setNestedModel(root);
            outerVirtualModel.moveLimitFrom(limitSource);
            outerVirtualModel.moveJoinAliasFrom(limitSource);
            outerVirtualModel.setSelectModelType((rewriteStatus & REWRITE_STATUS_OUTER_VIRTUAL_IS_SELECT_CHOOSE) != 0 ? IQueryModel.SELECT_MODEL_CHOOSE : IQueryModel.SELECT_MODEL_VIRTUAL);
            outerVirtualModel.copyHints(model.getHints());
            root = outerVirtualModel;
        }

        if ((rewriteStatus & REWRITE_STATUS_USE_DISTINCT_MODEL) != 0) {
            distinctModel.setNestedModel(root);
            distinctModel.moveLimitFrom(root);
            distinctModel.copyHints(model.getHints());
            root = distinctModel;
        }

        if ((rewriteStatus & REWRITE_STATUS_USE_GROUP_BY_MODEL) == 0 && groupByModel.getSampleBy() != null) {
            throw SqlException.$(groupByModel.getSampleBy().position, "at least one aggregation function must be present in 'select' clause");
        }

        if (model != root) {
            root.setUnionModel(model.getUnionModel());
            root.setSetOperationType(model.getSetOperationType());
            root.setModelPosition(model.getModelPosition());
            root.setOriginatingViewNameExpr(model.getOriginatingViewNameExpr());
            root.setViewNameExpr(model.getViewNameExpr());
            if (model.isUpdate()) {
                root.setIsUpdate(true);
                root.copyUpdateTableMetadata(model);
            }
        }
        root.setCacheable(model.isCacheable());
        // Ensure SUBSAMPLE propagates to the returned root model.
        // When translation is redundant, SUBSAMPLE may remain on the original
        // model (limitSource) and needs to move to root before it's returned.
        return replaceAndTransferDependents(model, root);
    }

    /**
     * Rewrites queries like
     * <p>
     * SELECT last(timestamp) FROM table_name;
     * </p>
     * into query which can is optimised search
     * <p>
     * SELECT timestamp from table_name LIMIT -1;
     * </p>
     * Apart from the last() function, also supports single first/min/max functions.
     */
    private void rewriteSingleFirstLastGroupBy(IQueryModel model) {
        if (!model.isOptimisable()) {
            return;
        }
        final IQueryModel nested = model.getNestedModel();

        if (
                nested != null
                        && nested.getJoinModels().size() == 1
                        && model.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY
                        && nested.getNestedModel() == null
                        && nested.getTableName() != null
                        && model.getSampleBy() == null
                        && !model.hasGroupingSets()
                        && model.getGroupBy().size() == 0
        ) {
            final ObjList<QueryColumn> queryColumns = model.getBottomUpColumns();

            if (nested.getTimestamp() == null || queryColumns.size() > 1) {
                rewriteSingleFirstLastGroupBy(nested);
                return;
            }

            // designated timestamp column name
            final CharSequence timestampColumn = nested.getTimestamp().token;
            final QueryColumn column = queryColumns.get(0);
            final ExpressionNode ast = column.getAst();
            CharSequence token = null;
            CharSequence rhs = null;
            if (ast != null) {
                token = ast.token;
                rhs = ast.rhs == null ? null : ast.rhs.token;
            }

            // type 1: add order by clause and changing model type (last/max)
            // type 2: only by change model type to erase group by (first/min)
            int optimisationType = 0;
            if (rhs != null && ast.type == FUNCTION && Chars.equals(timestampColumn, rhs)) {
                if (Chars.equalsIgnoreCase("last", token) || Chars.equalsIgnoreCase("max", token)) {
                    optimisationType = 1;
                } else if (Chars.equalsIgnoreCase("first", token) || Chars.equalsIgnoreCase("min", token)) {
                    optimisationType = 2;
                }
            }

            if (optimisationType == 1 || optimisationType == 2) {
                final IQueryModel newNested = queryModelPool.next();
                final ExpressionNode lowerLimitNode = expressionNodePool.next();
                lowerLimitNode.token = "1";
                lowerLimitNode.type = CONSTANT;
                model.setLimit(lowerLimitNode, null);
                model.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);

                final CharSequence oldToken = ast.token;
                ast.token = rhs;
                ast.paramCount = 0;
                ast.type = LITERAL;
                model.replaceColumnNameMap(column.getAlias(), oldToken, ast.token);

                final ExpressionNode newTimestampNode = expressionNodePool.next();
                newTimestampNode.token = timestampColumn;
                if (optimisationType == 1) {
                    newNested.addOrderBy(newTimestampNode, IQueryModel.ORDER_DIRECTION_DESCENDING);
                }
                newNested.setLimitAdvice(lowerLimitNode, null);
                if (nested.hasSharedRefs()) {
                    newNested.setNestedModel(nested);
                } else {
                    copyTableScan(nested, newNested);
                    // the table's scan is now this model's, and its hints (no_covering, no_index...) go with it
                    newNested.copyHints(nested.getHints());
                    newNested.copyHints(model.getHints());
                }
                model.setNestedModel(newNested);
            }
        }

        if (nested != null) {
            rewriteSingleFirstLastGroupBy(nested);
        }

        final IQueryModel union = model.getUnionModel();
        if (union != null) {
            rewriteSingleFirstLastGroupBy(union);
        }

        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteSingleFirstLastGroupBy(joinModels.getQuick(i));
        }
    }

    /**
     * Rewrites column references in the expression from the virtual timestamp alias to the source column.
     */
    private void rewriteTimestampColumnForOffset(ExpressionNode node, IQueryModel model) {
        // Get the alias to rewrite from - use stored alias or timestamp token
        CharSequence virtualTs = model.getTimestampOffsetAlias();
        if (virtualTs == null && model.getTimestamp() != null) {
            virtualTs = model.getTimestamp().token;
        }
        CharSequence sourceTs = model.getTimestampSourceColumn();
        if (virtualTs != null && sourceTs != null) {
            rewriteColumnReferences(node, virtualTs, sourceTs);
        }
    }

    private int rewriteTimestampMixedWithAggregates(@NotNull ExpressionNode node, @NotNull IQueryModel groupByModel) throws SqlException {
        int aggregates = 0;

        sqlNodeStack.clear();
        while (node != null) {
            if (node.rhs != null) {
                if (node.rhs.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(node.rhs.token)) {
                    // replace the aggregate with an alias
                    final QueryColumn existingColumn = findQueryColumnByAst(groupByModel.getBottomUpColumns(), node.rhs);
                    final CharSequence aggregateAlias;
                    if (existingColumn == null) {
                        // the aggregate is not already present in group by model, so add a column for it
                        aggregateAlias = createColumnAlias(node.rhs, groupByModel);
                        groupByModel.addBottomUpColumn(queryColumnPool.next().of(aggregateAlias, node.rhs));
                        aggregates++;
                    } else {
                        // yay! there is an existing column for the alias, let's use it
                        aggregateAlias = existingColumn.getAlias();
                    }
                    node.rhs = nextLiteral(aggregateAlias);
                } else {
                    sqlNodeStack.push(node.rhs);
                }
            }

            if (node.lhs != null) {
                if (node.lhs.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(node.lhs.token)) {
                    // replace the aggregate with an alias
                    final QueryColumn existingColumn = findQueryColumnByAst(groupByModel.getBottomUpColumns(), node.lhs);
                    final CharSequence aggregateAlias;
                    if (existingColumn == null) {
                        // the aggregate is not already present in group by model, so add a column for it
                        aggregateAlias = createColumnAlias(node.lhs, groupByModel);
                        groupByModel.addBottomUpColumn(queryColumnPool.next().of(aggregateAlias, node.lhs));
                        aggregates++;
                    } else {
                        // yay! there is an existing column for the alias, let's use it
                        aggregateAlias = existingColumn.getAlias();
                    }
                    node.lhs = nextLiteral(aggregateAlias);
                } else {
                    node = node.lhs;
                }
            } else {
                if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            }
        }
        return aggregates;
    }

    // the intent is to either validate top-level columns in select columns or replace them with function calls
    // if columns do not exist. ownText is false for a model from the SQL of a regular view inlined into the
    // query, which always reads such a name as a function call, so the view means the same wherever it is read.
    // In the query's own text a bare name becomes a function call only while allowBareNoArgCalls is true;
    // otherwise it stays a column reference and fails to resolve when the column does not exist.
    private void rewriteTopLevelLiteralsToFunctions(IQueryModel model, boolean ownText, boolean allowBareNoArgCalls) {
        if (!model.isOptimisable()) {
            return;
        }
        final IQueryModel nested = model.getNestedModel();
        if (nested != null) {
            rewriteTopLevelLiteralsToFunctions(
                    nested,
                    ownText && nested.getOriginatingViewNameExpr() == null,
                    allowBareNoArgCalls
            );
            final ObjList<QueryColumn> columns = model.getColumns();
            final int n = columns.size();
            if (n > 0) {
                for (int i = 0; i < n; i++) {
                    final QueryColumn qc = columns.getQuick(i);
                    final ExpressionNode node = qc.getAst();
                    if (node.type == LITERAL) {
                        if (nested.getAliasToColumnMap().contains(node.token)) {
                            continue;
                        }

                        if ((!ownText || allowBareNoArgCalls)
                                && functionParser.getFunctionFactoryCache().isValidNoArgFunction(node)) {
                            node.type = FUNCTION;
                            if (ownText && bareNoArgCallPositions != null) {
                                bareNoArgCallNames.add(Chars.toString(node.token));
                                bareNoArgCallPositions.add(node.position);
                            }
                        }
                    } else {
                        model.addField(qc);
                    }
                }
            } else {
                model.copyColumnsFrom(nested, queryColumnPool, expressionNodePool);
            }
        }
    }

    /**
     * Lifts trivial expressions such as {@code A + 1} out of a GROUP BY when several keys share
     * the same underlying column. Triggered when a VIRTUAL wraps a single-join, non-union,
     * non-sample-by GROUP BY.
     * <p>
     * Inspired by ClickBench Q35:
     * <pre>
     * SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c
     * FROM hits
     * GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3
     * ORDER BY c DESC
     * LIMIT 10;
     * </pre>
     * After parsing, the model tree wraps the GROUP BY (with all four keys) in an outer VIRTUAL.
     * The four keys all derive from {@code ClientIP}, so grouping by them produces the same set
     * of groups as grouping by {@code ClientIP} alone with the offsets recomputed in the
     * projection. This method removes the redundant keys from the GROUP BY and moves the
     * surviving expressions up to the VIRTUAL:
     * <pre>
     * SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, c   -- outer VIRTUAL recomputes the offsets
     * FROM (
     *   SELECT ClientIP, COUNT(*) AS c                               -- inner GROUP BY keys on ClientIP only
     *   FROM hits
     *   GROUP BY ClientIP
     *   ORDER BY c DESC
     *   LIMIT 10
     * );
     * </pre>
     * Detection: for each nested GROUP BY column take its base token - either the literal itself
     * or the column inside a trivial two-arg operation like {@code A + k} or {@code k + A} - and
     * lift candidates whose base appears more than once.
     * <p>
     * LIMIT interaction: when the outer VIRTUAL has a LIMIT and the nested GROUP BY does not,
     * push the LIMIT down so the group-by factory can report a bounded cursor size. The push
     * is gated on every ORDER BY token resolving against the GROUP BY's output; otherwise an
     * ORDER BY referencing a virtual-only alias (such as a folded constant after DISTINCT)
     * would attach to the limited GROUP BY and fail to resolve at code-generation time.
     */
    private void rewriteTrivialGroupByExpressions(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        // First we want to see if this is an appropriate model to make this transformation.
        // Grouping sets reference their keys by GROUP BY node, so lifting a key out of the
        // GROUP BY would leave the sets pointing at a key the factory no longer has.
        final IQueryModel nestedModel = model.getNestedModel();
        if (nestedModel != null
                && model.getSelectModelType() == IQueryModel.SELECT_MODEL_VIRTUAL
                && nestedModel.getSelectModelType() == IQueryModel.SELECT_MODEL_GROUP_BY
                && nestedModel.getJoinModels().size() == 1
                && nestedModel.getUnionModel() == null
                && nestedModel.getSampleBy() == null
                && !nestedModel.hasGroupingSets()) {
            trivialExpressions.clear();
            trivialExpressionCandidates.clear();

            final ObjList<QueryColumn> nestedColumns = nestedModel.getColumns();
            trivialExpressionCandidates.setAll(nestedColumns.size(), null);

            for (int i = 0, n = nestedColumns.size(); i < n; i++) {
                final QueryColumn nestedColumn = nestedColumns.getQuick(i);
                final ExpressionNode nestedAst = nestedColumn.getAst();
                if (nestedAst.type == OPERATION && nestedAst.paramCount == 2) {
                    // Is it an operation we care about?
                    // Check if it's a simple pattern, e.g. A + 1 or 1 + A.
                    trivialExpressionVisitor.clear();
                    traversalAlgo.traverse(nestedAst, trivialExpressionVisitor);
                    if (trivialExpressionVisitor.isTrivial()) {
                        final CharSequence token = trivialExpressionVisitor.getColumnNode() != null
                                ? trivialExpressionVisitor.getColumnNode().token
                                : null;
                        if (token != null) {
                            // Add it to candidates list.
                            trivialExpressions.inc(token);
                            // Put the literal to the candidate list, so that we don't have
                            // to look it up later.
                            trivialExpressionCandidates.setQuick(i, token);
                        }
                    }
                }

                // Or if it's a literal, add it, in case we have A, A + 1.
                if (nestedAst.type == LITERAL) {
                    trivialExpressions.inc(nestedAst.token);
                }
            }

            boolean anyCandidates = false;
            for (int i = 0, n = trivialExpressions.size(); i < n; i++) {
                anyCandidates |= trivialExpressions.get(trivialExpressions.keys().getQuick(i)) > 1;
            }

            if (anyCandidates) {
                for (int i = nestedColumns.size() - 1; i > 0; i--) {
                    final QueryColumn nestedColumn = nestedColumns.getQuick(i);
                    final ExpressionNode nestedAst = nestedColumn.getAst();

                    // If there is a matching column in this model, we can lift the candidate up.
                    final CharSequence currentAlias = model.getColumnNameToAliasMap().get(nestedColumn.getAlias());
                    if (currentAlias != null) {
                        if (nestedAst.type == FUNCTION) {
                            // Don't pull a function up.
                            continue;
                        }

                        final CharSequence candidate = trivialExpressionCandidates.getQuick(i);
                        // Check if the candidate is valid to be pulled up.
                        if (candidate != null && trivialExpressions.get(candidate) > 1) {
                            assert nestedAst.type == OPERATION;
                            // Remove from current, keep in new.
                            final QueryColumn currentColumn = model.getAliasToColumnMap().get(currentAlias);
                            currentColumn.of(currentColumn.getAlias(), nestedColumn.getAst());

                            final CharSequence liftedAlias = nestedColumn.getAlias();
                            final int nestedColumnIndex = nestedModel.getColumnAliasIndex(liftedAlias);
                            nestedModel.removeColumn(nestedColumnIndex);
                            // The lifted key now lives in the outer VIRTUAL, so the nested GROUP BY
                            // no longer has a key column matching it. Drop the stale alias reference
                            // left behind in the nested GROUP BY list; validateGroupByColumns rejects
                            // a LITERAL key whose alias is missing from the model. Expression keys
                            // (e.g. ClientIP - 1) remain because validateGroupByColumns matches them
                            // against the surviving base column instead.
                            final ObjList<ExpressionNode> nestedGroupBy = nestedModel.getGroupBy();
                            for (int gi = 0, gn = nestedGroupBy.size(); gi < gn; gi++) {
                                final ExpressionNode groupByNode = nestedGroupBy.getQuick(gi);
                                if (groupByNode.type == LITERAL && Chars.equalsIgnoreCase(groupByNode.token, liftedAlias)) {
                                    nestedGroupBy.remove(gi);
                                    break;
                                }
                            }
                        }
                    }
                }

                // Push limit from virtual down to group by only if every ORDER BY token resolves
                // against a group-by output. ORDER BY may sit anywhere in the nested chain
                // below the VIRTUAL, so walk down and check them all. Otherwise the later
                // rewriteOrderBy attaches the ORDER BY (e.g. a folded constant alias after
                // DISTINCT) to the limited group-by where it cannot bind, and generateOrderBy
                // crashes at code-generation time.
                final ExpressionNode lo = model.getLimitLo();
                final ExpressionNode hi = model.getLimitHi();
                if (lo != null && nestedModel.getLimitLo() == null && nestedModel.getLimitHi() == null
                        && allOrderByColumnsPresentIn(model, nestedModel)) {
                    nestedModel.setLimit(lo, hi);
                    model.setLimit(null, null);
                }
            }
        }

        // recurse
        rewriteTrivialGroupByExpressions(nestedModel);
        final IQueryModel union = model.getUnionModel();
        if (union != null) {
            rewriteTrivialGroupByExpressions(union);
        }
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            rewriteTrivialGroupByExpressions(joinModels.getQuick(i));
        }
    }

    private ExpressionNode rewriteWindowJoinBoundLiteral(
            ExpressionNode node,
            IQueryModel masterModel,
            IQueryModel slaveModel
    ) throws SqlException {
        if (node == null || node.type != LITERAL) {
            return node;
        }
        final int dot = Chars.indexOfLastUnquoted(node.token, '.');
        if (dot == -1) {
            return node;
        }
        final CharSequence prefix = node.token.subSequence(0, dot);
        if (matchesModelAlias(prefix, slaveModel)) {
            throw SqlException.$(node.position, "RANGE BETWEEN expression must not reference right table columns");
        }
        if (matchesModelAlias(prefix, masterModel)) {
            return nextLiteral(node.token.subSequence(dot + 1, node.token.length()), node.position);
        }
        return node;
    }

    // Runs a PIVOT IN sub-query and adds the distinct values it returns to the values of its FOR column.
    // requirementPosition is where a function the sub-query may not run surfaces in the compiled SQL, or -1 for
    // its own position, see preparePivotForSelectSubquery().
    private void runPivotInSubquery(
            PivotForColumn pivotForColumn,
            ExpressionNode subQueryNode,
            SqlCompiler compiler,
            int forValueCombinations,
            int maxPivotProducedColumns,
            int requirementPosition,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        // Each FOR column's subquery gets its own check, collected in this optimiser's
        // list in FOR order, and the statement's plan takes the whole list over in
        // generateSelectOneShot(). The subquery is generated by a separate pooled
        // compiler, whose optimiser has its own (empty) list, so this nested generate
        // cannot take over the checks of earlier FOR columns: only a PIVOT nested in the
        // subquery itself would give the subquery's plan checks, which are then its own.
        // No QueryProgress of its own: the subquery runs here, inside the statement's
        // compile, and again before each later execution of a cached plan, inside that
        // execution's QueryProgress. Its own would register, log and trace each run as
        // a separate query carrying the statement's text, and a trace matched by text
        // could then be taken for the statement's.
        // The values are the plan's: a cached plan re-runs the subquery to check them.
        // The check exists before the subquery's plan does and takes the plan over as
        // the borrowed compiler returns it, so whatever fails afterwards closes the
        // plan with the check.
        final PivotInListCheck check = new PivotInListCheck(subQueryNode.position);
        // Code generation creates the sub-query's scalar functions after optimiseExpressionModels()
        // has left the sub-query, so a view compile flags the sub-query again for them.
        final boolean wasViewMetadataSubquery = sqlExecutionContext.isViewMetadataSubquery();
        sqlExecutionContext.setViewMetadataSubquery(wasViewMetadataSubquery || sqlExecutionContext.isViewCompile());
        try {
            // The borrowed compiler did not parse this model, so it must not retry: a retry
            // re-parses its lexer, which holds the statement it compiled last. When a table
            // the sub-query reads goes out of date, the exception propagates to whatever
            // compiles this statement, which holds the statement's text and can retry it.
            final RecordCursorFactory inListFactory = check.of(
                    compiler.generateSelectWithoutRetries(subQueryNode.queryModel, sqlExecutionContext, false),
                    hasOrderBy(subQueryNode.queryModel)
            );
            checkDeferredViewMetadataRequirements();
            final RecordMetadata inListMetadata = inListFactory.getMetadata();
            final int columnCount = inListMetadata.getColumnCount();
            if (columnCount != 1) {
                throw SqlException
                        .$(subQueryNode.position, "PIVOT IN subquery must return exactly one column, got ")
                        .put(columnCount);
            }
            final int columnType = inListMetadata.getColumnMetadata(0).getColumnType();
            final boolean quote = switch (ColumnType.tagOf(columnType)) {
                case ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.TIMESTAMP,
                     ColumnType.DATE, ColumnType.CHAR, ColumnType.UUID, ColumnType.IPv4, ColumnType.ARRAY,
                     ColumnType.LONG128, ColumnType.LONG256 -> true;
                default -> false;
            };
            int valueCount = 0;
            tempCharSequenceHashSet.clear();
            pivotAliasMap.clear();
            pivotAliasSequenceMap.clear();

            try (RecordCursor cursor = inListFactory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    final Record record = cursor.getRecord();
                    boolean isNull = printRecordColumnOrNull(record, inListMetadata, tmpStringSink, subQueryNode.position);
                    if (!tempCharSequenceHashSet.add(tmpStringSink)) {
                        continue;
                    }
                    check.addExpected(tmpStringSink);
                    CharacterStoreEntry quotedCse = characterStore.newEntry();
                    if (quote && !isNull) {
                        quotedCse.put('\'');
                    }
                    quotedCse.put(tmpStringSink);
                    if (quote && !isNull) {
                        quotedCse.put('\'');
                    }

                    addPivotInValue(pivotForColumn, quotedCse.toImmutable(), subQueryNode.position);
                    valueCount++;
                    if (forValueCombinations * valueCount > maxPivotProducedColumns) {
                        throw SqlException
                                .$(subQueryNode.position, "PIVOT produces too many columns: ")
                                .put(forValueCombinations * valueCount)
                                .put(", limit is ")
                                .put(maxPivotProducedColumns);
                    }
                }
            }
            if (valueCount == 0) {
                throw SqlException.$(subQueryNode.position, "PIVOT IN subquery returned empty result set");
            }
            pivotInListChecks.add(check);
        } catch (Throwable th) {
            // The borrowed compiler sees the sub-query only, so it reports a function that a view's
            // definition writes at its position in that definition, not in the compiled SQL.
            if (th instanceof SqlException e && e.isFunctionNotAllowed() && requirementPosition > -1) {
                e.setPosition(requirementPosition);
            }
            // the statement fails with th, and a failure to close the plan travels
            // with it as suppressed, as try-with-resources would attach it
            Misc.free(check, th);
            throw th;
        } finally {
            sqlExecutionContext.setViewMetadataSubquery(wasViewMetadataSubquery);
        }
    }

    // The bytes a scan of source reads for each row to compute a column of the model over it, see
    // addComputedRowColumn(): those of the columns of source its expression, and the window of a window function,
    // name, see scannedBytesPerRow(), or -1 when they name none.
    private long scannedBytesPerRowOfColumn(QueryColumn column, @Nullable IQueryModel source) {
        if (source == null) {
            return -1;
        }
        long bytes = scannedBytesPerRowOfLiterals(column.getAst(), source);
        if (column.isWindowExpression()) {
            final WindowExpression windowExpression = (WindowExpression) column;
            final ObjList<ExpressionNode> partitionBy = windowExpression.getPartitionBy();
            for (int i = 0, n = partitionBy.size(); i < n; i++) {
                bytes = addScannedBytes(bytes, scannedBytesPerRowOfLiterals(partitionBy.getQuick(i), source));
            }
            final ObjList<ExpressionNode> orderBy = windowExpression.getOrderBy();
            for (int i = 0, n = orderBy.size(); i < n; i++) {
                bytes = addScannedBytes(bytes, scannedBytesPerRowOfLiterals(orderBy.getQuick(i), source));
            }
        }
        return bytes;
    }

    // The bytes a scan of source reads for each row of the columns of source the expression names, or -1 when it names
    // none. A sub-query of the expression reads the columns of its own FROM clause.
    private long scannedBytesPerRowOfLiterals(@Nullable ExpressionNode node, IQueryModel source) {
        if (node == null || node.queryModel != null) {
            return -1;
        }
        if (node.type == LITERAL) {
            return scannedBytesPerRow(getSourceColumnType(source, node.token));
        }
        long bytes = -1;
        if (node.paramCount < 3) {
            bytes = addScannedBytes(bytes, scannedBytesPerRowOfLiterals(node.lhs, source));
            bytes = addScannedBytes(bytes, scannedBytesPerRowOfLiterals(node.rhs, source));
        } else {
            for (int i = 0, n = node.args.size(); i < n; i++) {
                bytes = addScannedBytes(bytes, scannedBytesPerRowOfLiterals(node.args.getQuick(i), source));
            }
        }
        return bytes;
    }

    /**
     * Copies the provided order by advice into the given model.
     *
     * @param model                  The target model
     * @param advice                 The order by advice to copy
     * @param orderByMnemonic        The advice 'strength'
     * @param orderByDirectionAdvice The advice direction
     * @return boolean Don't pass through orderByMnemonic if `allowPropagationOfOrderByAdvice = false`
     */
    private int setAndCopyAdvice(IQueryModel model, ObjList<ExpressionNode> advice, int orderByMnemonic, IntList orderByDirectionAdvice) {
        if (model.getAllowPropagationOfOrderByAdvice()) {
            model.setOrderByAdviceMnemonic(orderByMnemonic);
            model.copyOrderByAdvice(advice);
            model.copyOrderByDirectionAdvice(orderByDirectionAdvice);
            return orderByMnemonic;
        }
        return OrderByMnemonic.ORDER_BY_UNKNOWN;
    }

    private CharSequence setAndGetModelAlias(IQueryModel model) {
        CharSequence name = model.getName();
        if (name != null) {
            return name;
        }
        ExpressionNode alias = makeJoinAlias();
        model.setAlias(alias);
        return alias.token;
    }

    /**
     * Relocates an explicit TIMESTAMP() clause from a join-holder FROM-item model into its own
     * join branch, so the clause resolves against the branch's OUTPUT metadata instead of the
     * join-wide metadata (where an unqualified name colliding with another branch's column is
     * deliberately reported as not found by JoinRecordMetadata). This keeps the parser-level
     * scope of the clause: a FROM item's TIMESTAMP clause designates a column of that FROM item,
     * matching the bare-table join-branch semantics.
     * <p>
     * The method walks from the holder through pure pass-through NONE models to find the branch's
     * name source, then either assigns the clause directly onto a table/table-function head, or
     * splices a synthetic entity CHOOSE wrapper directly under the holder and parks the clause
     * there. Join-holder heads (e.g. select-less parenthesized joins) have no single branch
     * namespace to sink into and are left to the caller's historical hoist.
     *
     * @param holder the SELECT_MODEL_NONE FROM-item model carrying the clause; it is joinModels[0]
     *               of the enclosing join and has a non-null timestamp
     * @return true when the branch receives the clause and the caller must qualify the hoisted
     * reference; false when the branch head is not a recognized shape and the caller keeps the
     * historical hoist
     */
    private boolean sinkTimestampClauseIntoJoinBranch(IQueryModel holder) {
        // find the name source: descend through pure pass-through NONE models; mirroring
        // skipNoneTypeModels, a nested join holder is NOT a pass-through - stepping into one of
        // its branches would source names that drop the other branches' columns
        IQueryModel head = holder.getNestedModel();
        while (
                head != null
                        && head.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                        && head.getBottomUpColumns().size() == 0
                        && head.getTableNameExpr() == null
                        && head.getJoinModels().size() == 1
                        && head.getNestedModel() != null
        ) {
            head = head.getNestedModel();
        }
        if (head == null || head.getJoinModels().size() > 1) {
            // join-holder head: no single namespace for the clause
            return false;
        }
        if (head.getTableNameExpr() != null) {
            if (head.hasSharedRefs()) {
                return false;
            }
            // table / table-function head: the clause resolves against the table's own metadata,
            // where input and output metadata are the same object - the bare-table semantics
            head.setTimestamp(holder.getTimestamp());
            head.setExplicitTimestamp(holder.isExplicitTimestamp());
        } else if (head.getBottomUpColumns().size() > 0) {
            // projecting head (CHOOSE/VIRTUAL/GROUP_BY/WINDOW/DISTINCT, or the first arm of a
            // union): splice a synthetic entity CHOOSE wrapper directly under the holder, above
            // the entire branch (including any union chain), and park the clause on it. The
            // wrapper never mutates the head, which may be a shared (CTE) model.
            final IQueryModel wrapper = queryModelPool.next();
            wrapper.setSelectModelType(IQueryModel.SELECT_MODEL_CHOOSE);
            wrapper.setNestedModel(holder.getNestedModel());
            wrapper.setModelPosition(head.getModelPosition());
            // INVARIANT: copy ALL head columns, in order. For a confirmation clause,
            // generateSelectChoose elides the wrapper on the alias==token entity check alone,
            // without re-checking the column count, so a partial copy would silently prune
            // branch output columns.
            final ObjList<QueryColumn> headColumns = head.getBottomUpColumns();
            for (int i = 0, n = headColumns.size(); i < n; i++) {
                wrapper.addBottomUpColumnIfNotExists(nextColumn(headColumns.getQuick(i).getAlias()));
            }
            wrapper.setTimestamp(holder.getTimestamp());
            wrapper.setExplicitTimestamp(holder.isExplicitTimestamp());
            holder.setNestedModel(wrapper);
        } else {
            // unrecognized head shape - keep the historical hoist
            return false;
        }
        // Clear the unqualified clause so later walks cannot hoist it into the join namespace.
        // The caller hoists a separate branch-qualified reference.
        holder.setTimestamp(null);
        holder.setExplicitTimestamp(false);
        return true;
    }

    private IQueryModel skipNoneTypeModels(IQueryModel model) {
        while (
                model != null
                        && model.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE
                        && model.getTableName() == null
                        && model.getTableNameFunction() == null
                        && model.getJoinModels().size() == 1
                        && model.getWhereClause() == null
                        && model.getLatestBy().size() == 0
                        // rewriteSampleBy keeps SAMPLE BY FILL on this model, which has no table
                        // when grouping sets sample a sub-query, and generateFill looks for it here.
                        && !hasNonNoneRewrittenFill(model)
        ) {
            model = model.getNestedModel();
        }
        return model;
    }

    // Starts the propagation of the columns of a read of a view in kept-whole mode, see setSubQueryKeptWhole().
    // The read counts the rows of the SELECT of the view: the columns of that SELECT, and of each branch of its
    // set operation, are the outputs a read of the view can name.
    private void startKeptWholePropagation(IQueryModel root) {
        isSubQueryKeptWhole = true;
        keptWholeWork = 0;
        notifyKeptWholePoolListener(keptWholeColumnIndexes);
        notifyKeptWholePoolListener(keptWholeColumnJoins);
        notifyKeptWholePoolListener(keptWholeColumnOrigins);
        notifyKeptWholePoolListener(keptWholeNeededOrigins);
        notifyKeptWholePoolListener(keptWholeOrigins);
        notifyKeptWholePoolListener(keptWholeOutputLayers);
        notifyKeptWholePoolListener(keptWholeReachedReaders);
        notifyKeptWholePoolListener(keptWholeReaderOrigins);
        notifyKeptWholePoolListener(keptWholeServedOrigins);
        notifyKeptWholePoolListener(keptWholeWithheldJoins);
        // The sets grow with the outputs of the view. Taken from the pool, they go with the rest of the memory of the
        // propagation once it ends, see releaseKeptWholeMemory().
        keptWholeNeededBy = nextKeptWholeSet();
        keptWholeServedBy = nextKeptWholeSet();
        final IQueryModel view = skipNoneTypeModels(root.getNestedModel());
        assert view != null : "a read of a view counts the rows of a SELECT";
        keptWholeOutputCount = view.getColumns().size();
        for (IQueryModel branch = view; branch != null; branch = branch.getUnionModel()) {
            keptWholeOutputLayers.add(branch);
        }
    }

    private ExpressionNode substituteLateralCountPlaceholder(ExpressionNode node, ExpressionNode replacement) {
        if (node == null) {
            return null;
        }
        if (node.type == LITERAL
                && Chars.equals(node.token, LateralJoinRewriter.LATERAL_COUNT_PLACEHOLDER)) {
            return ExpressionNode.deepClone(expressionNodePool, replacement);
        }
        node.lhs = substituteLateralCountPlaceholder(node.lhs, replacement);
        node.rhs = substituteLateralCountPlaceholder(node.rhs, replacement);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            node.args.setQuick(i, substituteLateralCountPlaceholder(node.args.getQuick(i), replacement));
        }
        return node;
    }

    /**
     * Moves reversible join clauses, such as a.x = b.x from table "from" to table "to".
     *
     * @param to      target table index
     * @param from    source table index
     * @param context context of target table index
     * @return false if "from" is outer joined table, otherwise - true
     */
    private boolean swapJoinOrder(IQueryModel parent, int to, int from, final JoinContext context) {
        ObjList<IQueryModel> joinModels = parent.getJoinModels();
        IQueryModel jm = joinModels.getQuick(from);
        if (joinBarriers.contains(jm.getJoinType())) {
            return false;
        }

        final JoinContext that = jm.getJoinContext();
        if (that != null && that.parents.contains(to)) {
            swapJoinOrder0(parent, jm, to, context);
        }
        return true;
    }

    private void swapJoinOrder0(IQueryModel parent, IQueryModel jm, int to, JoinContext jc) {
        final JoinContext that = jm.getJoinContext();
        clausesToSteal.clear();
        int zc = that.aIndexes.size();
        for (int z = 0; z < zc; z++) {
            if (that.aIndexes.getQuick(z) == to || that.bIndexes.getQuick(z) == to) {
                clausesToSteal.add(z);
            }
        }

        // we check that parent contains "to", so we must have something to do
        assert clausesToSteal.size() > 0;

        if (clausesToSteal.size() < zc) {
            IQueryModel target = parent.getJoinModels().getQuick(to);
            if (jc == null) {
                target.setContext(jc = contextPool.next());
            }
            jc.slaveIndex = to;
            jm.setContext(moveClauses(parent, that, jc, clausesToSteal));
            if (target.getJoinType() == IQueryModel.JOIN_CROSS) {
                target.setJoinType(IQueryModel.JOIN_INNER);
            }
        }
    }

    // Takes the work of adding count entries to the sets of the propagation in kept-whole mode, and returns whether the
    // propagation may do it. Past KEPT_WHOLE_WORK_LIMIT it may not, and the caller gives the column every output, or
    // collects no output whose reads keep a join model whole. Either way, emitKeptWholeProjection() keeps whole every
    // sub-query it decides on from then on, see isKeptWholeWorkExhausted().
    private boolean takeKeptWholeWork(long count) {
        if (count > KEPT_WHOLE_WORK_LIMIT - keptWholeWork) {
            keptWholeWork = KEPT_WHOLE_WORK_LIMIT;
            return false;
        }
        keptWholeWork += count;
        keptWholeOriginAddCount += count;
        return true;
    }

    private void traverseNamesAndIndices(IQueryModel parent, ExpressionNode node) throws SqlException {
        literalCollectorAIndexes.clear();
        literalCollectorBIndexes.clear();

        literalCollectorANames.clear();
        literalCollectorBNames.clear();

        literalCollector.withModel(parent);
        literalCollector.resetCounts();
        traversalAlgo.traverse(node.lhs, literalCollector.lhs());
        traversalAlgo.traverse(node.rhs, literalCollector.rhs());
    }

    /**
     * Tries to evaluate the expression as a non-negative long constant.
     * Returns -1 if the expression contains column references (dynamic bound).
     * Returns {@link Long#MAX_VALUE} if expr is null.
     */
    private long tryEvalNonNegativeLongConstant(ExpressionNode expr, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (expr != null) {
            // Walk the expression tree iteratively to detect column references.
            // If found, the expression is dynamic — return -1 without parsing.
            // This avoids a catch-all SqlException that would mask real parse errors.
            sqlNodeStack.clear();
            ExpressionNode node = expr;
            while (node != null || !sqlNodeStack.isEmpty()) {
                if (node != null) {
                    if (node.type == LITERAL) {
                        return -1;
                    }
                    if (node.paramCount < 3) {
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                        node = node.lhs;
                    } else {
                        for (int i = 0, n = node.paramCount; i < n; i++) {
                            sqlNodeStack.push(node.args.getQuick(i));
                        }
                        node = null;
                    }
                    continue;
                }
                node = sqlNodeStack.poll();
            }

            final Function func = functionParser.parseFunction(expr, EmptyRecordMetadata.INSTANCE, sqlExecutionContext);
            if (!func.isConstant()) {
                Misc.free(func);
                return -1;
            }

            try {
                long value;
                if (!(func instanceof CharConstant)) {
                    value = func.getLong(null);
                } else {
                    long tmp = func.getChar(null) - '0';
                    value = tmp > -1 && tmp < 10 ? tmp : Numbers.LONG_NULL;
                }

                if (value < 0) {
                    throw SqlException.$(expr.position, "non-negative integer expression expected");
                }
                return value;
            } catch (UnsupportedOperationException | ImplicitCastException e) {
                throw SqlException.$(expr.position, "integer expression expected");
            } finally {
                Misc.free(func);
            }
        }
        return Long.MAX_VALUE;
    }

    private boolean tryPushFilterIntoSetOperationBranches(ExpressionNode node, IQueryModel parent, IQueryModel nested) throws SqlException {
        // Only push filters on the designated timestamp into union branches.
        // Timestamp filters enable partition pruning — the only high-value optimization here.
        // Non-timestamp filters risk type mismatches and column resolution issues across branches.
        // Find the timestamp alias from any branch. The first branch may obscure
        // the raw timestamp (e.g. SAMPLE BY wraps it in timestamp_floor), so we
        // iterate until one resolves. When found on a non-first branch, map back
        // to the first branch's alias at the same column position, since UNION
        // output names come from the first branch.
        CharSequence timestamp = null;
        for (IQueryModel b = nested; b != null; b = b.getUnionModel()) {
            CharSequence branchTs = findTimestamp(b);
            if (branchTs != null) {
                if (b == nested) {
                    timestamp = branchTs;
                } else {
                    ObjList<QueryColumn> branchCols = b.getBottomUpColumns();
                    ObjList<QueryColumn> firstCols = nested.getBottomUpColumns();
                    for (int i = 0, n = branchCols.size(); i < n; i++) {
                        if (Chars.equals(branchCols.getQuick(i).getAlias(), branchTs)) {
                            timestamp = firstCols.getQuick(i).getAlias();
                            break;
                        }
                    }
                }
                break;
            }
        }
        if (timestamp == null || !referencesOnlyTimestampAliasRecursive(node, timestamp, null)) {
            return false;
        }

        if (!isRepeatableGroupingSetsPredicate(node)) {
            for (IQueryModel b = nested; b != null; b = b.getUnionModel()) {
                if (b.hasGroupingSets()) {
                    // A grouping-set barrier can retain the parent filter after partial pushdown.
                    // Keep volatile or unknown functions there so no branch evaluates them twice.
                    return false;
                }
            }
        }

        boolean allPushed = true;
        IQueryModel branch = nested;
        while (branch != null) {
            // Skip branches where pushing could change semantics
            if (branch.getLatestBy().size() > 0
                    || branch.getLimitLo() != null
                    || branch.getLimitHi() != null
                    || (branch.getSampleBy() != null && !canPushToSampleBy(branch, literalCollectorANames))
            ) {
                allPushed = false;
                branch = branch.getUnionModel();
                continue;
            }
            try {
                ExpressionNode clone = deepClone(expressionNodePool, node);
                traversalAlgo.traverse(clone, literalCheckingVisitor.of(parent.getAliasToColumnMap()));
                traversalAlgo.traverse(clone, literalRewritingVisitor.of(parent.getAliasToColumnNameMap()));
                // For non-first branches, remap aliases by position.
                // In UNION ALL, columns match by position, not name.
                if (branch != nested) {
                    ObjList<QueryColumn> branchCols = branch.getBottomUpColumns();
                    tempAliasRewriteMap.clear();
                    collectPositionalAliasRemap(clone, nested, branchCols);
                    if (tempAliasRewriteMap.size() > 0) {
                        traversalAlgo.traverse(clone, literalRewritingVisitor.of(tempAliasRewriteMap));
                    }
                }
                if (allLiteralsMatchBranch(clone, branch.getAliasToColumnMap())
                        && isGroupingSetsPushdownSafe(branch, clone, null)) {
                    addWhereNode(branch, clone);
                } else {
                    allPushed = false;
                }
            } catch (NonLiteralException ignore) {
                allPushed = false;
                // evaluate before acquiring the log ring slot: a throwing argument would
                // unwind past I$() and leak the slot, wedging the ring for all producers
                final CharSequence branchTableName = branch.getTableName();
                LOG.debug().$("skipping filter push-down into set operation branch: column resolves to expression, not literal [filter=").$(node).$(", branch=").$(branchTableName).I$();
            }
            branch = branch.getUnionModel();
        }
        return allPushed;
    }

    private CharSequence validateColumnAndGetAlias(IQueryModel model, CharSequence columnName, int dot, int position) throws SqlException {
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        CharSequence alias = null;
        if (dot == -1) {
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel jm = joinModels.getQuick(i);
                if (jm.getColumnNameToAliasMap().excludes(columnName)) {
                    continue;
                }
                if (alias != null) {
                    throw SqlException.ambiguousColumn(position, columnName);
                }
                alias = jm.getColumnNameToAliasMap().get(columnName);
            }
        } else {
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                final IQueryModel jm = joinModels.getQuick(i);
                final ExpressionNode tableAlias = jm.getAlias() != null ? jm.getAlias() : jm.getTableNameExpr();
                if (Chars.equalsIgnoreCase(tableAlias.token, columnName, 0, dot)) {
                    alias = jm.getColumnNameToAliasMap().get(columnName);
                    if (alias == null) {
                        alias = jm.getColumnNameToAliasMap().get(columnName, dot + 1, columnName.length());
                    }
                }
            }
        }
        return alias;
    }

    /**
     * Validates column reference alias (e.g. that the literal is a reference to an existing column or alias). When
     * the reference is valid, the method returns index of the table where reference is pointing. That is index of
     * table in the join clause. If the literal references the current projection, the table index is -1.
     * <p>
     * The validation order: the innerVirtualModel represent the current projection. If the referenced column is found
     * there first, this is where the search stops. The innerVirtualModel is allowed to be null, in which case the
     * validation is performed against the baseModel and its join model. In the joins referenced column must be
     * unambiguous.
     *
     * @param baseModel         we are rewriting models recursively, for every iteration there is "model" and "baseModel", the former
     *                          is the user-provided projection, the latter is the effective source of columns (excluding the projection
     *                          itself)
     * @param innerVirtualModel the model that contains the projection, this is not the "model" but a copy that maintains columns
     *                          added to the projection.
     * @param literal           the literal that references something, this could be either the projection itself or the base model
     * @param dot               index of '.' character in the literal, assuming this character would separate table alias and column name.
     *                          -1 when dot is missing. When dot is present, the literal will not be matched to the projection. We assume this is a
     *                          reference to the base model.
     * @param position          literal position in the SQL text to aid SQL error reporting
     * @param groupByCall       flag indicating that the return value is required, which is in turn asking to ignore projection lookup.
     *                          This lookup will be unhandled when the return value is needed to disambiguate the column name.
     * @return -1 if literal was matched to the projection, otherwise 0-based index of the join model where it was matched.
     * @throws SqlException exception is throw when literal could not be matched, or it matches several models at the same time (ambiguous).
     */
    private int validateColumnAndGetModelIndex(
            IQueryModel baseModel,
            IQueryModel innerVirtualModel,
            CharSequence literal,
            int dot,
            int position,
            boolean groupByCall
    ) throws SqlException {
        final ObjList<IQueryModel> joinModels = baseModel.getJoinModels();
        int index = -1;
        if (dot == -1) {
            if (innerVirtualModel != null && innerVirtualModel.getAliasToColumnMap().contains(literal) && !groupByCall) {
                // For now, most places ignore the return values, except one - adding missing table prefixes in group-by
                // cases. We do not yet support projection reference in group-by. When we do, we will need to deal with
                // -1 there.
                return -1;
            }
            for (int i = 0, n = joinModels.size(); i < n; i++) {
                IQueryModel jm = joinModels.getQuick(i);
                if (jm.getAliasToColumnMap().excludes(literal)) {
                    continue;
                }
                if (index != -1) {
                    throw SqlException.ambiguousColumn(position, literal);
                }
                index = i;
            }

            if (index == -1) {
                throw SqlException.invalidColumn(position, literal);
            }
        } else {
            index = baseModel.getModelAliasIndex(literal, 0, dot);
            if (index == -1) {
                throw SqlException.$(position, "Invalid table name or alias");
            }
            if (joinModels.getQuick(index).getAliasToColumnMap().excludes(literal, dot + 1, literal.length())) {
                throw SqlException.invalidColumn(position, literal);
            }
        }
        return index;
    }

    private void validateConstOrRuntimeConstFunction(ExpressionNode expr, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (expr != null) {
            final Function func = functionParser.parseFunction(expr, EmptyRecordMetadata.INSTANCE, sqlExecutionContext);
            try {
                if (!func.isConstant() && !func.isRuntimeConstant()) {
                    throw SqlException.$(expr.position, "timezone must be a constant expression of STRING or CHAR type");
                }
            } finally {
                Misc.free(func);
            }
        }
    }

    // throws exception if given node tree contains reference to aggregate or window function that are not allowed in GROUP BY clause
    private void validateGroupByExpression(@Transient ExpressionNode node, int originalNodePosition) throws SqlException {
        try {
            validateNotAggregateOrWindowFunction(node);

            sqlNodeStack.clear();
            while (node != null) {
                if (node.paramCount < 3) {
                    if (node.rhs != null) {
                        validateNotAggregateOrWindowFunction(node.rhs);
                        sqlNodeStack.push(node.rhs);
                    }

                    if (node.lhs != null) {
                        validateNotAggregateOrWindowFunction(node.lhs);
                        node = node.lhs;
                    } else {
                        if (!sqlNodeStack.isEmpty()) {
                            node = sqlNodeStack.poll();
                        } else {
                            node = null;
                        }
                    }
                } else {
                    for (int i = 1, k = node.paramCount; i < k; i++) {
                        ExpressionNode e = node.args.getQuick(i);
                        validateNotAggregateOrWindowFunction(e);
                        sqlNodeStack.push(e);
                    }

                    ExpressionNode e = node.args.getQuick(0);
                    validateNotAggregateOrWindowFunction(e);
                    node = e;
                }
            }
        } catch (SqlException sqle) {
            if (originalNodePosition > -1) {
                sqle.setPosition(originalNodePosition);
            }
            throw sqle;
        }
    }

    private void validateHorizonJoinGroupBy(
            ObjList<QueryColumn> selectColumns,
            ObjList<ExpressionNode> groupByColumns
    ) throws SqlException {
        // Validate each GROUP BY column matches a non-aggregate SELECT column
        for (int i = 0, n = groupByColumns.size(); i < n; i++) {
            ExpressionNode groupByCol = groupByColumns.getQuick(i);

            // Handle GROUP BY column index (e.g., GROUP BY 1, 2)
            if (groupByCol.type == CONSTANT) {
                try {
                    int columnIdx = Numbers.parseInt(groupByCol.token);
                    // group by column index is 1-based
                    if (columnIdx < 1 || columnIdx > selectColumns.size()) {
                        throw SqlException.$(groupByCol.position, "GROUP BY position ")
                                .put(columnIdx).put(" is not in select list");
                    }
                    QueryColumn qc = selectColumns.getQuick(columnIdx - 1);
                    ExpressionNode selectAst = qc.getAst();
                    // Validate that the referenced column is not an aggregate
                    if (selectAst.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(selectAst.token)) {
                        throw SqlException.$(groupByCol.position, "HORIZON JOIN GROUP BY cannot reference aggregate column at position ")
                                .put(columnIdx);
                    }
                    // Index references are always valid if they point to non-aggregate columns
                    continue;
                } catch (NumericException e) {
                    // Not a valid number, treat as regular expression
                }
            }

            boolean found = false;
            int dotPos = Chars.indexOfLastUnquoted(groupByCol.token, '.');
            boolean groupByHasTablePrefix = dotPos >= 0;

            // Check if this GROUP BY column matches any non-aggregate SELECT column.
            // Requires exact expression match (with table prefix tolerance) or alias match.
            // Unlike regular GROUP BY, HORIZON JOIN doesn't extract a virtual model, so
            // GROUP BY expressions must exactly match SELECT expressions.
            for (int j = 0, m = selectColumns.size(); j < m; j++) {
                QueryColumn selectCol = selectColumns.getQuick(j);
                ExpressionNode selectAst = selectCol.getAst();

                // Skip aggregate functions
                if (selectAst.type == FUNCTION && functionParser.getFunctionFactoryCache().isGroupBy(selectAst.token)) {
                    continue;
                }

                // Compare expressions while accounting for table prefixes (e.g., t.qty vs qty, h.offset vs offset)
                if (compareExpressionsWithTablePrefixes(groupByCol, selectAst)) {
                    found = true;
                    break;
                }

                // Check if GROUP BY column matches SELECT column by alias
                // Only allow this if GROUP BY doesn't have a table prefix (e.g., GROUP BY sym matches alias sym)
                // because alias doesn't preserve table prefix information
                if (!groupByHasTablePrefix && Chars.equalsIgnoreCase(groupByCol.token, selectCol.getAlias())) {
                    found = true;
                    break;
                }
            }

            if (!found) {
                throw SqlException.$(groupByCol.position, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
            }
        }

        // Check that all non-aggregate SELECT columns are covered by GROUP BY
        for (int i = 0, n = selectColumns.size(); i < n; i++) {
            QueryColumn selectCol = selectColumns.getQuick(i);
            ExpressionNode selectAst = selectCol.getAst();

            // Skip aggregate columns
            boolean isAggregate = selectAst.type == FUNCTION && selectAst.windowExpression == null
                    && functionParser.getFunctionFactoryCache().isGroupBy(selectAst.token);
            if (!isAggregate) {
                isAggregate = checkForChildAggregates(selectAst);
            }
            if (isAggregate) {
                continue;
            }

            boolean covered = false;
            for (int j = 0, m = groupByColumns.size(); j < m; j++) {
                ExpressionNode groupByCol = groupByColumns.getQuick(j);

                // Handle GROUP BY column index (e.g., GROUP BY 1, 2)
                if (groupByCol.type == CONSTANT) {
                    try {
                        int columnIdx = Numbers.parseInt(groupByCol.token);
                        if (columnIdx >= 1 && columnIdx <= selectColumns.size() && (columnIdx - 1) == i) {
                            covered = true;
                            break;
                        }
                    } catch (NumericException e) {
                        // Not a valid number, fall through to expression matching
                    }
                }

                // Expression comparison (with table prefix handling)
                if (compareExpressionsWithTablePrefixes(groupByCol, selectAst)) {
                    covered = true;
                    break;
                }

                // Alias match (only if GROUP BY doesn't have table prefix)
                int dotPos = Chars.indexOfLastUnquoted(groupByCol.token, '.');
                if (dotPos < 0 && Chars.equalsIgnoreCase(groupByCol.token, selectCol.getAlias())) {
                    covered = true;
                    break;
                }
            }

            if (!covered) {
                throw SqlException.$(selectAst.position, "non-aggregate column must be included in HORIZON JOIN GROUP BY clause");
            }
        }
    }

    /**
     * Validates that WHERE, ORDER BY, and JOIN ON clauses do not contain window functions.
     * Window functions are not allowed in these clauses per SQL standard.
     * This recursively checks all nested and joined models.
     *
     * @param model The query model to validate
     * @throws SqlException if a window function is found in WHERE, ORDER BY, or JOIN ON clause
     */
    private void validateNoWindowFunctionsInWhereClauses(IQueryModel model) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        // Check WHERE clause of this model
        ExpressionNode where = model.getWhereClause();
        if (where != null && checkForWindowFunctionsOrNames(where)) {
            // Find the position of the window function for the error message
            int position = findWindowFunctionOrNamePosition(where);
            throw SqlException.$(position, "window function is not allowed in WHERE clause");
        }

        // Check ORDER BY clause of this model
        ObjList<ExpressionNode> orderBy = model.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            ExpressionNode node = orderBy.getQuick(i);
            if (checkForWindowFunctionsOrNames(node)) {
                int position = findWindowFunctionOrNamePosition(node);
                throw SqlException.$(position, "window function is not allowed in ORDER BY clause");
            }
        }

        // Check JOIN criteria of this model
        ExpressionNode joinCriteria = model.getJoinCriteria();
        if (joinCriteria != null && checkForWindowFunctionsOrNames(joinCriteria)) {
            int position = findWindowFunctionOrNamePosition(joinCriteria);
            throw SqlException.$(position, "window function is not allowed in JOIN ON clause");
        }

        // Recursively check nested model
        validateNoWindowFunctionsInWhereClauses(model.getNestedModel());

        // Recursively check all join models (including their join criteria)
        ObjList<IQueryModel> joinModels = model.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            validateNoWindowFunctionsInWhereClauses(joinModels.getQuick(i));
        }

        // Recursively check union model
        validateNoWindowFunctionsInWhereClauses(model.getUnionModel());
    }

    /**
     * Validates that a window expression does not contain window functions in its
     * PARTITION BY or ORDER BY clauses. Window functions are not allowed in these
     * clauses per SQL standard.
     *
     * @param windowExpr The window expression to validate
     * @throws SqlException if a window function is found in PARTITION BY or ORDER BY
     */
    private void validateNoWindowFunctionsInWindowSpec(WindowExpression windowExpr) throws SqlException {
        // Check PARTITION BY
        ObjList<ExpressionNode> partitionBy = windowExpr.getPartitionBy();
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            ExpressionNode node = partitionBy.getQuick(i);
            if (checkForChildWindowFunctions(sqlNodeStack, node)) {
                throw SqlException.$(node.position, "window function is not allowed in PARTITION BY clause");
            }
        }

        // Check ORDER BY
        ObjList<ExpressionNode> orderBy = windowExpr.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            ExpressionNode node = orderBy.getQuick(i);
            if (checkForChildWindowFunctions(sqlNodeStack, node)) {
                throw SqlException.$(node.position, "window function is not allowed in ORDER BY clause of window specification");
            }
        }
    }

    private void validateNotAggregateOrWindowFunction(ExpressionNode node) throws SqlException {
        if (node.type == FUNCTION) {
            if (functionParser.getFunctionFactoryCache().isGroupBy(node.token)) {
                throw SqlException.$(node.position, "aggregate functions are not allowed in GROUP BY");
            }
            if (functionParser.getFunctionFactoryCache().isWindow(node.token)) {
                throw SqlException.$(node.position, "window functions are not allowed in GROUP BY");
            }
        }
    }

    /**
     * Validates that a column reference in a window function argument can be resolved.
     * <p>
     * This catches invalid SQL like: {@code SELECT x as a, x as b, sum(sum(b) OVER ()) OVER () FROM t}
     * <p>
     * The problem: when the same column has multiple aliases ({@code x as a, x as b}), the second
     * alias internally stores a reference to the first alias's token, not the original column.
     * So {@code b}'s AST contains literal "a", not "x". When a window function references {@code b},
     * we must verify this alias chain resolves to an actual table column.
     * <p>
     * Valid cases that should NOT throw:
     * <ul>
     *   <li>{@code f(x) as c, lag(c)} - alias references a function result</li>
     *   <li>{@code x as a, sum(a)} - alias references a table column directly</li>
     *   <li>Table has column matching the alias name - normal column renaming handles it</li>
     * </ul>
     *
     * @param node              Original expression node (for error position)
     * @param token             The resolved token to validate
     * @param translatingModel  Model containing column-to-alias mappings
     * @param innerVirtualModel Model containing projection aliases
     * @param baseModel         Base model with actual table columns
     */
    private ExpressionNode validateWindowColumnReference(
            ExpressionNode node,
            CharSequence token,
            IQueryModel translatingModel,
            IQueryModel innerVirtualModel,
            IQueryModel baseModel
    ) throws SqlException {
        // If the table has a column with this name, normal flow handles renaming (e.g., b -> b1)
        if (columnExistsInJoinTree(baseModel, token)) {
            return null;
        }

        // Check if token exists as a projection alias
        LowerCaseCharSequenceObjHashMap<QueryColumn> aliasMap = innerVirtualModel.getAliasToColumnMap();
        int aliasIndex = aliasMap.keyIndex(token);
        if (aliasIndex >= 0) {
            // Not an alias - will be handled by normal flow
            return null;
        }

        // Token is a projection alias. Check what it references.
        QueryColumn aliasedColumn = aliasMap.valueAtQuick(aliasIndex);
        ExpressionNode aliasAst = aliasedColumn.getAst();

        // Only validate if alias references a column (LITERAL). Functions, constants, etc. are fine.
        if (aliasAst.type != ExpressionNode.LITERAL) {
            return null;
        }

        // The alias references another literal. Verify that literal resolves to a table column.
        CharSequence referencedToken = aliasAst.token;
        boolean inTranslatingModel = translatingModel.getAliasToColumnMap().get(token) != null;
        boolean isTableColumn = columnExistsInJoinTree(baseModel, referencedToken);

        if (!inTranslatingModel && !isTableColumn) {
            // The alias references another alias that doesn't resolve to a table column
            throw SqlException.invalidColumn(node.position, node.token);
        }

        return aliasAst;
    }

    private void validateWindowFunctions(
            IQueryModel model, SqlExecutionContext sqlExecutionContext, int recursionLevel
    ) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }

        if (recursionLevel > maxRecursion) {
            throw SqlException.$(0, "SQL model is too complex to evaluate");
        }

        if (model.getSelectModelType() == IQueryModel.SELECT_MODEL_WINDOW) {
            final ObjList<QueryColumn> queryColumns = model.getColumns();
            for (int i = 0, n = queryColumns.size(); i < n; i++) {
                QueryColumn qc = queryColumns.getQuick(i);
                if (qc.isWindowExpression()) {
                    normalizeWindowFrame((WindowExpression) qc, sqlExecutionContext);
                }
            }
        }

        // Validate named window definitions (WINDOW clause). Referenced definitions were already
        // validated above via resolved copies, but unreferenced definitions need validation too.
        LowerCaseCharSequenceObjHashMap<WindowExpression> namedWindows = model.getNamedWindows();
        if (namedWindows.size() > 0) {
            ObjList<CharSequence> keys = namedWindows.keys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                WindowExpression ac = namedWindows.get(keys.getQuick(i));
                if (ac != null) {
                    normalizeWindowFrame(ac, sqlExecutionContext);
                }
            }
        }

        validateWindowFunctions(model.getNestedModel(), sqlExecutionContext, recursionLevel + 1);

        // join models
        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            validateWindowFunctions(model.getJoinModels().getQuick(i), sqlExecutionContext, recursionLevel + 1);
        }

        validateWindowFunctions(model.getUnionModel(), sqlExecutionContext, recursionLevel + 1);
    }

    private void validateWindowJoins(
            IQueryModel model,
            SqlExecutionContext sqlExecutionContext,
            int recursionLevel
    ) throws SqlException {
        if (model == null || !model.isOptimisable()) {
            return;
        }
        if (recursionLevel > maxRecursion) {
            throw SqlException.$(0, "SQL model is too complex to evaluate");
        }

        if (isWindowJoin(model)) {
            for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
                IQueryModel windowJoinModel = model.getJoinModels().get(i);
                if (windowJoinModel.getJoinType() != IQueryModel.JOIN_WINDOW) {
                    continue;
                }
                WindowJoinContext context = windowJoinModel.getWindowJoinContext();
                long lo = 0, hi = 0;
                switch (context.getLoKind()) {
                    case WindowJoinContext.PRECEDING: {
                        long val = tryEvalNonNegativeLongConstant(context.getLoExpr(), sqlExecutionContext);
                        if (val == -1) {
                            context.setDynamicLo(true);
                        } else {
                            lo = val;
                        }
                        break;
                    }
                    case WindowJoinContext.FOLLOWING: {
                        long val = tryEvalNonNegativeLongConstant(context.getLoExpr(), sqlExecutionContext);
                        if (val == -1) {
                            context.setDynamicLo(true);
                        } else {
                            lo = val;
                            if (lo == Long.MAX_VALUE) {
                                lo = Long.MIN_VALUE;
                            } else {
                                lo *= -1;
                            }
                        }
                        break;
                    }
                }
                if (!context.isDynamicLo() && (lo == Long.MIN_VALUE || lo == Long.MAX_VALUE)) {
                    throw SqlException.position(context.getLoKindPos()).put("unbounded preceding/following is not supported in WINDOW joins");
                }

                switch (context.getHiKind()) {
                    case WindowJoinContext.PRECEDING: {
                        long val = tryEvalNonNegativeLongConstant(context.getHiExpr(), sqlExecutionContext);
                        if (val == -1) {
                            context.setDynamicHi(true);
                        } else {
                            hi = val;
                            if (hi == Long.MAX_VALUE) {
                                hi = Long.MIN_VALUE;
                            } else {
                                hi *= -1;
                            }
                        }
                        break;
                    }
                    case WindowJoinContext.FOLLOWING: {
                        long val = tryEvalNonNegativeLongConstant(context.getHiExpr(), sqlExecutionContext);
                        if (val == -1) {
                            context.setDynamicHi(true);
                        } else {
                            hi = val;
                        }
                        break;
                    }
                }
                if (!context.isDynamicHi() && (hi == Long.MIN_VALUE || hi == Long.MAX_VALUE)) {
                    throw SqlException.position(context.getHiKindPos()).put("unbounded preceding/following is not supported in WINDOW joins");
                }
                context.setHi(hi);
                context.setLo(lo);

                if (context.isDynamicLo() || context.isDynamicHi()) {
                    final IQueryModel masterModel = model.getJoinModels().get(0);
                    if (context.isDynamicLo()) {
                        ExpressionNode loExpr = context.getLoExpr();
                        loExpr = rewriteWindowJoinBoundLiteral(loExpr, masterModel, windowJoinModel);
                        context.setLoExpr(loExpr, context.getLoExprPos());
                        resolveWindowJoinBoundColumns(loExpr, masterModel, windowJoinModel);
                    }
                    if (context.isDynamicHi()) {
                        ExpressionNode hiExpr = context.getHiExpr();
                        hiExpr = rewriteWindowJoinBoundLiteral(hiExpr, masterModel, windowJoinModel);
                        context.setHiExpr(hiExpr, context.getHiExprPos());
                        resolveWindowJoinBoundColumns(hiExpr, masterModel, windowJoinModel);
                    }
                }
            }
        }

        validateWindowJoins(model.getNestedModel(), sqlExecutionContext, recursionLevel + 1);
        for (int i = 1, n = model.getJoinModels().size(); i < n; i++) {
            validateWindowJoins(model.getJoinModels().get(i).getNestedModel(), sqlExecutionContext, recursionLevel + 1);
        }
        validateWindowJoins(model.getUnionModel(), sqlExecutionContext, recursionLevel + 1);
    }

    /**
     * Wraps a predicate in an and_offset expression for timestamp predicate pushdown.
     * The and_offset wrapper indicates that interval extraction should apply an offset.
     *
     * @param predicate the predicate to wrap
     * @param model     the model containing timestamp offset info
     * @return the wrapped expression: and_offset(predicate, unit, offset)
     */
    private ExpressionNode wrapInAndOffset(ExpressionNode predicate, IQueryModel model) {
        // Create: and_offset(predicate, unit, offset)
        // This is an internal pseudo-function used to pass offset information to WhereClauseParser.
        // It is NOT a user-facing function - WhereClauseParser consumes it during interval extraction.
        //
        // The optimizer intrinsically understands dateadd(char, int, timestamp) and pushes
        // predicates through it by wrapping them with offset adjustment info.
        // See TimestampAddFunctionFactory for the dateadd function definition.
        ExpressionNode wrapper = expressionNodePool.next().of(
                FUNCTION,
                "and_offset",
                0,
                predicate.position
        );
        wrapper.paramCount = 3;
        wrapper.isOptimiserAndOffset = true;
        hasOptimiserAndOffsets = true;

        // Unit as constant char (quoted to match dateadd format)
        CharacterStoreEntry unitEntry = characterStore.newEntry();
        unitEntry.put('\'').put(model.getTimestampOffsetUnit()).put('\'');
        ExpressionNode unitNode = expressionNodePool.next().of(
                CONSTANT,
                unitEntry.toImmutable(),
                0,
                0
        );

        // Offset value as constant (int, matching dateadd's signature)
        CharacterStoreEntry offsetEntry = characterStore.newEntry();
        offsetEntry.put(model.getTimestampOffsetValue());
        ExpressionNode offsetNode = expressionNodePool.next().of(
                CONSTANT,
                offsetEntry.toImmutable(),
                0,
                0
        );

        // Add arguments to wrapper (args list is pre-initialized in ExpressionNode)
        // Note: args are stored in reverse order for rendering, so add [offset, unit, predicate]
        wrapper.args.add(offsetNode);
        wrapper.args.add(unitNode);
        wrapper.args.add(predicate);

        return wrapper;
    }

    @NotNull
    private IQueryModel wrapWithSelectModel(IQueryModel model, int columnCount) {
        final IQueryModel outerModel = createWrapperModel(model);
        // then create columns on the outermost model
        for (int i = 0; i < columnCount; i++) {
            QueryColumn qcFrom = model.getBottomUpColumns().getQuick(i);
            outerModel.addBottomUpColumnIfNotExists(nextColumn(qcFrom.getAlias()));
        }
        return outerModel;
    }

    @NotNull
    private IQueryModel wrapWithSelectModel(IQueryModel model, IntList insetColumnIndexes, ObjList<QueryColumn> insertColumnAliases, CharSequence timestampAlias) {
        final IQueryModel _model = createWrapperModel(model);

        // These are merged columns, the assumption is that the insetColumnIndexes are ordered.
        // This loop will fail miserably in indexes are unordered.
        final int src1ColumnCount = model.getBottomUpColumns().size();
        final int src2ColumnCount = insetColumnIndexes.size();
        for (int i = 0, k = 0, m = 0; i < src1ColumnCount || k < src2ColumnCount; m++) {
            if (k < src2ColumnCount && insetColumnIndexes.getQuick(k) == m) {
                final QueryColumn column = insertColumnAliases.get(k);
                // insert column at this position, this column must reference our timestamp, that
                // comes out of the group-by result set, but with user-provided aliases.
                if (column.getAst().type == LITERAL) {
                    _model.addBottomUpColumnIfNotExists(nextColumn(column.getAlias(), timestampAlias));
                } else {
                    _model.addBottomUpColumnIfNotExists(column);
                }
                k++;
            } else {
                final QueryColumn qcFrom = model.getBottomUpColumns().getQuick(i);
                _model.addBottomUpColumnIfNotExists(nextColumn(qcFrom.getAlias()));
                i++;
            }
        }

        return _model;
    }

    private IQueryModel wrapWithSelectWildcard(IQueryModel model) throws SqlException {
        final IQueryModel outerModel = createWrapperModel(model);
        outerModel.addBottomUpColumn(nextColumn("*"));
        return outerModel;
    }

    static boolean checkForChildWindowFunctions(ArrayDeque<ExpressionNode> sqlNodeStack, ExpressionNode node) {
        sqlNodeStack.clear();
        while (node != null) {
            if (node.windowExpression != null) {
                return true;
            }
            if (node.paramCount < 3) {
                if (node.rhs != null) {
                    if (node.rhs.windowExpression != null) {
                        return true;
                    }
                    sqlNodeStack.push(node.rhs);
                }

                if (node.lhs != null) {
                    if (node.lhs.windowExpression != null) {
                        return true;
                    }
                    node = node.lhs;
                } else if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            } else {
                // for nodes with paramCount >= 3, arguments are stored in args list (e.g., CASE expressions)
                for (int i = 0, k = node.paramCount; i < k; i++) {
                    ExpressionNode arg = node.args.getQuick(i);
                    if (arg != null) {
                        if (arg.windowExpression != null) {
                            return true;
                        }
                        sqlNodeStack.push(arg);
                    }
                }
                if (!sqlNodeStack.isEmpty()) {
                    node = sqlNodeStack.poll();
                } else {
                    node = null;
                }
            }
        }
        return false;
    }

    /**
     * Creates the cursor of a SHOW statement. The optimiser creates the first, to read the columns
     * of the statement, and code generation creates one for each further read of the statement, see
     * {@code SqlCodeGenerator#generateShowQuery}. Like {@link TableUtils#createCursorFunction} for a
     * table function, this creates every cursor of the statement alike: a SHOW written in a view
     * reads the object it names through that view, like a table-name function in the view does, and
     * a SHOW in a sub-query of a view's expression reads it through the view the context reads the
     * sub-query through, see {@link ExpressionNode#tableFunctionView}.
     */
    static RecordCursorFactory createShowFactory(
            @NotNull FunctionParser functionParser,
            @NotNull IQueryModel model,
            @NotNull SqlExecutionContext executionContext,
            SqlParserCallback sqlParserCallback,
            Path path
    ) throws SqlException {
        final ExpressionNode viewNameExpr = model.getViewNameExpr();
        final SqlExecutionContext.TableFunctionView previousView = executionContext.getTableFunctionView();
        if (viewNameExpr != null) {
            executionContext.setTableFunctionView(TableUtils.getTableFunctionView(viewNameExpr, executionContext));
        }
        final RecordCursorFactory showFactory;
        try {
            final CharSequence objectDisclosingStatement = getObjectDisclosingStatement(model.getShowKind());
            if (objectDisclosingStatement != null) {
                // a materialized or live view may store what the statement lists only on the terms
                // of a function that does so, see SqlExecutionRequirements.DISCLOSES_OBJECTS, and
                // the parser callback adds what its own factory for the statement requires
                functionParser.addStatementRequirements(
                        model.getModelPosition(),
                        objectDisclosingStatement,
                        SqlExecutionRequirements.DISCLOSES_OBJECTS | sqlParserCallback.getShowExecutionRequirements(model),
                        executionContext
                );
            }
            showFactory = generateShowFactory(model, executionContext, sqlParserCallback, path);
        } finally {
            if (viewNameExpr != null) {
                executionContext.setTableFunctionView(previousView);
            }
        }
        // generateShowFactory() builds every SHOW cursor directly rather than through the function
        // parser, so nothing else records that this statement reads one. A WAL UPDATE may not read a cursor
        // at all - it is replicated as SQL and re-executed per node, and a SHOW returns
        // node-local state (the tables this process knows, this node's partition sizes on disk,
        // this node's configuration, this node's ACL) that nothing keeps aligned across nodes.
        // Several SHOW kinds set no table name expression at all, so the model's table-name walk
        // cannot see them either.
        functionParser.markCursorFunctionInstantiated();
        return showFactory;
    }

    static long evalNonNegativeLongConstantOrDie(FunctionParser functionParser, ExpressionNode expr, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (expr != null) {
            // Unlike tryEvalNonNegativeLongConstant, we don't catch SqlException here.
            // Parse errors (e.g. "invalid constant") must propagate to the caller.
            final Function func = functionParser.parseFunction(expr, EmptyRecordMetadata.INSTANCE, sqlExecutionContext);
            if (!func.isConstant()) {
                Misc.free(func);
                throw SqlException.$(expr.position, "constant expression expected");
            }

            try {
                long value;
                if (!(func instanceof CharConstant)) {
                    value = func.getLong(null);
                } else {
                    long tmp = func.getChar(null) - '0';
                    value = tmp > -1 && tmp < 10 ? tmp : Numbers.LONG_NULL;
                }

                if (value < 0) {
                    throw SqlException.$(expr.position, "non-negative integer expression expected");
                }
                return value;
            } catch (UnsupportedOperationException | ImplicitCastException e) {
                throw SqlException.$(expr.position, "integer expression expected");
            } finally {
                Misc.free(func);
            }
        }
        return Long.MAX_VALUE;
    }

    static QueryColumn findOutputColumn(IQueryModel model, CharSequence token) {
        QueryColumn column = model.getAliasToColumnMap().get(token);
        if (column == null) {
            int dot = Chars.indexOfLastUnquoted(token, '.');
            if (dot > -1) {
                column = model.getAliasToColumnMap().get(token, dot + 1, token.length());
            }
        }
        return column;
    }

    static boolean isZeroOnEmptyAggregate(ExpressionNode node) {
        return node != null
                && node.type == FUNCTION
                && (Chars.equalsIgnoreCase(node.token, "count")
                || Chars.equalsIgnoreCase(node.token, "count_distinct")
                || Chars.equalsIgnoreCase(node.token, "approx_count_distinct"));
    }

    static IQueryModel replaceAndTransferDependents(IQueryModel oldModel, IQueryModel newModel) {
        if (newModel != oldModel && oldModel != null) {
            if (oldModel.hasSharedRefs()) {
                newModel.copySharedRefs(oldModel);
            }
            if (oldModel.isLateralCountCoalesceRequired()) {
                newModel.setLateralCountCoalesceRequired(true);
                // the guard must travel with the flag, otherwise a run-time LIMIT would
                // silently fall back to unconditional compensation
                newModel.setLateralCountCoalesceGuard(oldModel.getLateralCountCoalesceGuard());
                ObjList<QueryColumn> templates = oldModel.getLateralCountTemplates();
                if (templates != newModel.getLateralCountTemplates()) {
                    for (int i = 0, n = templates.size(); i < n; i++) {
                        newModel.addLateralCountTemplate(templates.getQuick(i));
                    }
                }
                if (oldModel.isOptimisable()) {
                    oldModel.setLateralCountCoalesceRequired(false);
                    oldModel.setLateralCountCoalesceGuard(null);
                    templates.clear();
                }
            }
        }
        return newModel;
    }

    @SuppressWarnings({"unused", "RedundantThrows"})
    // this method is used by Enterprise version
    protected void authorizeColumnAccess(SqlExecutionContext executionContext, IQueryModel model) throws SqlException {
    }

    @SuppressWarnings("unused")
    protected void authorizeUpdate(IQueryModel updateQueryModel, TableToken token) {
    }

    void collectColumnRefCount(IQueryModel parent, IQueryModel queryModel) {
        if (queryModel == null) {
            return;
        }
        if (queryModel.getSelectModelType() != IQueryModel.SELECT_MODEL_CHOOSE && queryModel.getSelectModelType() != IQueryModel.SELECT_MODEL_VIRTUAL) {
            collectColumnRefCountRecursive(parent, queryModel);
            return;
        }
        ObjList<QueryColumn> columns = queryModel.getColumns();
        if (parent == null) {
            // init ref count to 1 for top queryModel
            for (int i = 0, n = columns.size(); i < n; i++) {
                queryModel.incrementColumnRefCount(columns.getQuick(i).getAlias(), 1);
            }
        }

        tempExprs.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            tempExprs.add(columns.getQuick(i).getAst());
        }
        if (queryModel.getOrderBy() != null) {
            tempExprs.addAll(queryModel.getOrderBy());
        }
        if (queryModel.getWhereClause() != null) {
            tempExprs.add(queryModel.getWhereClause());
        }
        if (queryModel.getLatestBy() != null) {
            tempExprs.addAll(queryModel.getLatestBy());
        }
        IQueryModel child = queryModel.getNestedModel();

        for (int i = 0, n = tempExprs.size(); i < n; i++) {
            final ExpressionNode ast = tempExprs.getQuick(i);
            if (ast != null) {
                sqlNodeStack.clear();
                sqlNodeStack.push(ast);
                while (!sqlNodeStack.isEmpty()) {
                    final ExpressionNode node = sqlNodeStack.pop();
                    if (node.type == LITERAL) {
                        final CharSequence columnRef = node.token;
                        final int dot = Chars.indexOfLastUnquoted(columnRef, '.');
                        if (dot == -1) {
                            if (child == null || !child.getAliasToColumnMap().contains(columnRef)) {
                                queryModel.incrementColumnRefCount(columnRef, 1);
                            }
                        } else {
                            final CharSequence tableName = columnRef.subSequence(0, dot);
                            final CharSequence columnName = columnRef.subSequence(dot + 1, columnRef.length());
                            if (queryModel.getAlias() != null && Chars.equalsIgnoreCase(tableName, queryModel.getAlias().token)) {
                                if (child == null || !child.getAliasToColumnMap().contains(columnName)) {
                                    queryModel.incrementColumnRefCount(columnRef, 1);
                                }
                            }
                        }
                    } else if (node.type == FUNCTION) {
                        if (node.paramCount < 3) {
                            if (node.rhs != null) {
                                sqlNodeStack.push(node.rhs);
                            }
                            if (node.lhs != null) {
                                sqlNodeStack.push(node.lhs);
                            }
                        } else {
                            for (int k = 0, m = node.paramCount; k < m; k++) {
                                sqlNodeStack.push(node.args.getQuick(k));
                            }
                        }
                    } else {
                        if (node.rhs != null) {
                            sqlNodeStack.push(node.rhs);
                        }
                        if (node.lhs != null) {
                            sqlNodeStack.push(node.lhs);
                        }
                    }
                }
            }
        }

        tempExprs.clear();
        if (parent != null) {
            columns = parent.getColumns();
            for (int i = 0, n = columns.size(); i < n; i++) {
                tempExprs.add(columns.getQuick(i).getAst());
            }
            int columnsSize = columns.size();
            // isRecordNotMaterialized flag indicates whether the generated RecordFactory will materialize records.
            // For materialized records, operations like ORDER BY/WHERE won't call the child queryModel's calculations.
            // For GroupBy, window functions, and joins, materialization depends on specific scenarios.
            boolean isRecordNotMaterialized = parent.getSelectModelType() == IQueryModel.SELECT_MODEL_VIRTUAL || parent.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE;
            if (isRecordNotMaterialized) {
                if (parent.getOrderBy() != null) {
                    tempExprs.addAll(parent.getOrderBy());
                }
                if (parent.getWhereClause() != null) {
                    tempExprs.add(parent.getWhereClause());
                }
                if (parent.getLatestBy() != null) {
                    tempExprs.addAll(parent.getLatestBy());
                }
            }

            for (int i = 0, n = tempExprs.size(); i < n; i++) {
                final ExpressionNode ast = tempExprs.getQuick(i);
                int refCount = 1;
                if (i < columnsSize && (parent.getSelectModelType() == IQueryModel.SELECT_MODEL_CHOOSE || parent.getSelectModelType() == IQueryModel.SELECT_MODEL_VIRTUAL)) {
                    refCount = parent.getRefCount(columns.getQuick(i).getAlias());
                }

                if (ast != null) {
                    sqlNodeStack.clear();
                    sqlNodeStack.push(ast);
                    while (!sqlNodeStack.isEmpty()) {
                        final ExpressionNode node = sqlNodeStack.pop();
                        if (node.type == LITERAL) {
                            final CharSequence columnRef = node.token;
                            final int dot = Chars.indexOfLastUnquoted(columnRef, '.');
                            if (dot == -1) {
                                queryModel.incrementColumnRefCount(columnRef, refCount);
                            } else {
                                final CharSequence tableName = columnRef.subSequence(0, dot);
                                final CharSequence columnName = columnRef.subSequence(dot + 1, columnRef.length());
                                if (queryModel.getAlias() != null && Chars.equalsIgnoreCase(tableName, queryModel.getAlias().token)) {
                                    queryModel.incrementColumnRefCount(columnName, refCount);
                                }
                            }
                        } else if (node.type == FUNCTION) {
                            if (node.paramCount < 3) {
                                if (node.rhs != null) {
                                    sqlNodeStack.push(node.rhs);
                                }
                                if (node.lhs != null) {
                                    sqlNodeStack.push(node.lhs);
                                }
                            } else {
                                for (int k = 0, m = node.paramCount; k < m; k++) {
                                    sqlNodeStack.push(node.args.getQuick(k));
                                }
                            }
                        } else {
                            if (node.rhs != null) {
                                sqlNodeStack.push(node.rhs);
                            }
                            if (node.lhs != null) {
                                sqlNodeStack.push(node.lhs);
                            }
                        }
                    }
                }
            }
        }

        collectColumnRefCountRecursive(parent, queryModel);
    }

    void collectColumnRefCountRecursive(IQueryModel parent, IQueryModel queryModel) {
        ObjList<IQueryModel> joinModels = queryModel.getJoinModels();
        for (int i = 1, n = joinModels.size(); i < n; i++) {
            collectColumnRefCount(parent, joinModels.getQuick(i));
        }
        collectColumnRefCount(parent, queryModel.getUnionModel());

        IQueryModel parentModel = queryModel;
        if (queryModel.getSelectModelType() == IQueryModel.SELECT_MODEL_NONE) {
            if (queryModel.getJoinModels().size() < 2) {
                if (queryModel.getTableNameExpr() != null) {
                    parentModel = null;
                } else {
                    parentModel = parent;
                }
            }
        }
        collectColumnRefCount(parentModel, queryModel.getNestedModel());
    }

    /**
     * Closes the PIVOT IN sub-query checks a compile collected and no plan took over, see
     * {@link #getPivotInListChecks()}.
     */
    void freePivotInListChecks() {
        CairoException.rethrowCleanupFailure(freePivotInListChecks(null));
    }

    /**
     * Closes the PIVOT IN sub-query checks a compile collected and no plan took over, every one
     * of them, also after a close fails, and empties the list, so that no later sweep closes a
     * check a second time.
     *
     * @param failure the failure in flight, which takes every close failure as suppressed, or
     *                null on a path that has not failed
     * @return {@code failure}, or the first close failure when {@code failure} is null
     */
    @Nullable Throwable freePivotInListChecks(@Nullable Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, pivotInListChecks);
        pivotInListChecks.clear();
        return failure;
    }

    /**
     * Closes the cursor-function factories {@link #parseFunctionAndEnumerateColumns} instantiated for
     * FROM/JOIN table functions and SHOW statements and that nothing else owns yet, folding close
     * failures into {@code failure} as suppressed exceptions, and the PIVOT IN sub-query checks of the
     * failed compile.
     * <p>
     * Compile paths that fail before they generate the statement's plan call this. A factory can
     * change hands before that point too: {@link #preparePivotForSelectSubquery} has a borrowed
     * compiler generate the plan of a PIVOT IN sub-query while the optimiser runs, and that plan
     * takes over the factories of the sub-query's models, and closes them when the optimiser
     * closes the plan. So this method closes only the factories still attached to their model, as
     * {@link #freeUnclaimedTableFactories} does.
     */
    void freeTableFactoriesInFlight(@NotNull Throwable failure) {
        freeUnclaimedTableFactories(failure);
        freePivotInListChecks(failure);
    }

    /**
     * Closes the cursor-function factories {@link #parseFunctionAndEnumerateColumns} instantiated
     * and code generation did not take over, and detaches each from its model.
     * <p>
     * The optimiser instantiates the factory of every model it optimises, and generation reaches
     * only the models the plan reads. A sub-query in a column the outer query does not select, in
     * a window column the optimiser dropped as a duplicate, or in a declared variable nothing
     * reads is optimised and never generated, so its factory stays open on a compile that
     * succeeds.
     * <p>
     * A caller may run this after a generation attempt, whether it returned or threw.
     * Generation detaches the model field it takes a factory from
     * ({@code SqlCodeGenerator#generateFunctionQuery}, {@code SqlCodeGenerator#generateShowQuery}),
     * and so does the generator's cleanup of a failed attempt
     * ({@code SqlCodeGenerator#freeTableNameFunctions}), so only a factory that is still its
     * model's table name function has no owner. A later generation of such a model instantiates
     * its factory again, as generation does for every read of a model after the first.
     *
     * @param failure the failure in flight, which takes every close failure as suppressed, or
     *                null on a path that has not failed
     * @return {@code failure}, or the first close failure when {@code failure} is null
     */
    @Nullable Throwable freeUnclaimedTableFactories(@Nullable Throwable failure) {
        for (int i = 0, n = tableFactoriesInFlight.size(); i < n; i++) {
            final RecordCursorFactory tableFactory = tableFactoriesInFlight.getQuick(i);
            final IQueryModel model = tableFactoryModelsInFlight.getQuick(i);
            if (model.getTableNameFunction() == tableFactory) {
                failure = Misc.freeBestEffort(failure, model.takeTableNameFunction());
            }
        }
        tableFactoriesInFlight.clear();
        tableFactoryDeferredRequirementsInFlight.clear();
        tableFactoryModelsInFlight.clear();
        return failure;
    }

    /**
     * The PIVOT IN subqueries the statement's plan depends on, see {@link PivotInListCheck}. The
     * caller takes them over and empties the list.
     */
    ObjList<PivotInListCheck> getPivotInListChecks() {
        return pivotInListChecks;
    }

    /**
     * Returns whether the order the last optimise() that is not nested in another required of the result of the
     * query, its {@code topLevelOrderByMnemonic}, changed the plan of the query. The query then plans otherwise as a
     * query of its own, which requires no order of its result, and the metadata of that plan may differ, such as by
     * the designated timestamp that the plan keeps when it drops the ORDER BY of a sub-query, see
     * {@code SqlCompilerImpl.optimiseViewQuery()}.
     */
    boolean hasTopLevelOrderChangedPlan() {
        return hasTopLevelOrderChangedPlan;
    }

    /**
     * Returns whether an optimise() since the last {@link #setOrderByKept} dropped the ORDER BY of a model whose
     * parent does not need its rows ordered, such as the ORDER BY of a sub-query the parent orders again. The plan
     * of a read that places the query on a side of a join other than the first keeps such an ORDER BY, see
     * {@code SqlCompilerImpl.optimiseViewQuery()}. The ORDER BY of a sub-query of an expression does not count: a
     * read of a view reads the tables of such a sub-query as the reader, see
     * {@code SqlUtil.collectTableColumnReads()}.
     */
    boolean isOrderByCleared() {
        return isOrderByCleared;
    }

    IQueryModel optimise(
            @Transient final IQueryModel model,
            @Transient SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        return optimise(model, sqlExecutionContext, sqlParserCallback, OrderByMnemonic.ORDER_BY_UNKNOWN);
    }

    IQueryModel optimise(
            @Transient final IQueryModel model,
            @Transient SqlExecutionContext sqlExecutionContext,
            SqlParserCallback sqlParserCallback,
            int topLevelOrderByMnemonic
    ) throws SqlException {
        if (optimiseDepth == 0) {
            hasTopLevelOrderChangedPlan = false;
            if (bareNoArgCallPositions != null) {
                bareNoArgCallNames.clear();
                bareNoArgCallPositions.clear();
            }
        }
        if (!model.isOptimisable()) {
            return model;
        }
        // Kept-whole mode applies to the propagation of the columns of this query only. The sub-queries optimise()
        // compiles on the way, those of expressions and PIVOT IN lists included, compile as any query does, and
        // the latter run, see setSubQueryKeptWhole().
        final boolean isKeptWhole = isSubQueryKeptWhole;
        isSubQueryKeptWhole = false;
        IQueryModel rewrittenModel = model;
        optimiseDepth++;
        try {
            rewrittenModel = bubbleUpOrderByAndLimitFromUnion(rewrittenModel);
            optimiseExpressionModels(rewrittenModel, sqlExecutionContext, sqlParserCallback, optimisingViewText);
            enumerateTableColumns(rewrittenModel, sqlExecutionContext, sqlParserCallback);
            rewrittenModel = rewritePivot(rewrittenModel, sqlExecutionContext);
            rewriteTopLevelLiteralsToFunctions(
                    rewrittenModel,
                    !optimisingViewText,
                    sqlExecutionContext.allowBareNoArgFunctionCalls()
            );
            rewriteSampleByFromTo(rewrittenModel);
            propagateHintsTo(rewrittenModel, rewrittenModel.getHints());
            rewrittenModel = rewriteSampleBy(rewrittenModel, sqlExecutionContext);
            rewrittenModel = rewriteSubsample(rewrittenModel, sqlExecutionContext);
            // Later passes operate on the desugared window/filter models, not raw SUBSAMPLE clauses.
            verifyNoResidualSubsample(rewrittenModel, false);

            rewrittenModel = moveOrderByFunctionsIntoOuterSelect(rewrittenModel);
            rewriteCount(rewrittenModel);
            resolveJoinColumns(rewrittenModel);
            optimiseBooleanNot(rewrittenModel);
            validateNoWindowFunctionsInWhereClauses(rewrittenModel);
            resolveWindowInheritance(rewrittenModel);
            resolveNamedWindows(rewrittenModel);
            lateralJoinRewriter.rewrite(rewrittenModel);
            rewrittenModel = rewriteDistinct(rewrittenModel);
            rewrittenModel = rewriteSelectClause(rewrittenModel, true, sqlExecutionContext, sqlParserCallback);
            verifyNoResidualSubsample(rewrittenModel, true);

            detectTimestampOffsetsRecursive(rewrittenModel);
            rewriteSingleFirstLastGroupBy(rewrittenModel);
            rewriteTrivialGroupByExpressions(rewrittenModel);
            optimiseJoins(rewrittenModel, sqlExecutionContext);
            collapseStackedChooseModels(rewrittenModel);
            if (configuration.isSqlLatestOnHoistEnabled()) {
                pushLatestByToTableModel(rewrittenModel, sqlExecutionContext);
            }
            rewriteCountDistinct(rewrittenModel);
            rewriteMultipleTermLimitedOrderByPart1(rewrittenModel);
            pushLimitFromChooseToNone(rewrittenModel, sqlExecutionContext);
            validateWindowFunctions(rewrittenModel, sqlExecutionContext, 0);
            validateWindowJoins(rewrittenModel, sqlExecutionContext, 0);
            rewriteOrderByPosition(rewrittenModel);
            rewriteOrderByPositionForUnionModels(rewrittenModel);
            rewrittenModel = rewriteOrderBy(rewrittenModel);
            if (topLevelOrderByMnemonic != OrderByMnemonic.ORDER_BY_UNKNOWN) {
                // optimiseOrderBy() changes no ORDER BY of the top-level model, whose order either way is required
                // or unknown, so the order the model requires of the models it reads decides the rest of the plan.
                // An optimise() nested in this one requires no order of its query.
                hasTopLevelOrderChangedPlan = nestedOrderByMnemonic(
                        rewrittenModel,
                        requiredOrderByMnemonic(rewrittenModel, topLevelOrderByMnemonic)
                ) != nestedOrderByMnemonic(
                        rewrittenModel,
                        requiredOrderByMnemonic(rewrittenModel, OrderByMnemonic.ORDER_BY_UNKNOWN)
                );
            }
            optimiseOrderBy(rewrittenModel, topLevelOrderByMnemonic);
            createOrderHash(rewrittenModel);
            moveWhereInsideSubQueries(rewrittenModel, sqlExecutionContext);
            eraseColumnPrefixInWhereClauses(rewrittenModel);
            if (hasOptimiserAndOffsets) {
                rebuildStrandedAndOffsets(rewrittenModel);
            }
            moveTimestampToChooseModel(rewrittenModel);
            try {
                if (isKeptWhole) {
                    startKeptWholePropagation(rewrittenModel);
                }
                propagateTopDownColumns(rewrittenModel, rewrittenModel.allowsColumnsChange());
            } finally {
                if (isKeptWhole) {
                    endKeptWholePropagation();
                }
            }
            rewriteMultipleTermLimitedOrderByPart2(rewrittenModel);
            rewrittenModel.recordViews(model.getReferencedViews());
            rewrittenModel.recordViewAudits(model.getViewAudits());
            authorizeColumnAccess(sqlExecutionContext, rewrittenModel);
            if (ALLOW_FUNCTION_MEMOIZATION) {
                collectColumnRefCount(null, rewrittenModel);
            }
            return rewrittenModel;
        } catch (Throwable th) {
            // The attempt is over, so close every factory it left on a model. Sweeping the model pool
            // covers each one from the moment it lands on a model, including a factory sitting on a
            // model that one of the rewrites above disconnected from the graph. The in-flight list
            // names the factories the optimiser opened: freeTableFactoriesInFlight() closes any the
            // sweep did not reach and empties the list.
            SqlCompilerImpl.freePooledTableNameFunctions(queryModelPool, th);
            freeTableFactoriesInFlight(th);
            throw th;
        } finally {
            isSubQueryKeptWhole = isKeptWhole;
            optimiseDepth--;
        }
    }

    void optimiseUpdate(
            IQueryModel updateQueryModel,
            SqlExecutionContext sqlExecutionContext,
            TableRecordMetadata metadata,
            SqlParserCallback sqlParserCallback
    ) throws SqlException {
        final IQueryModel selectQueryModel = updateQueryModel.getNestedModel();
        selectQueryModel.setIsUpdate(true);
        IQueryModel optimisedNested = optimise(selectQueryModel, sqlExecutionContext, sqlParserCallback);
        assert optimisedNested.isUpdate();
        // The parser hands a statement's views and view audits to its top model, which for an
        // UPDATE is this one. Code generation compiles the nested model into the cursor that reads
        // the rows, so they have to be on that one, or an UPDATE that reads an audited view records
        // nothing, and its plan never notices the view was redefined.
        optimisedNested.recordViews(updateQueryModel.getReferencedViews());
        optimisedNested.recordViewAudits(updateQueryModel.getViewAudits());
        updateQueryModel.setNestedModel(optimisedNested);

        // And then generate plan for UPDATE top level QueryModel
        validateUpdateColumns(updateQueryModel, metadata, sqlExecutionContext);
    }

    // Makes rewriteTopLevelLiteralsToFunctions() record each bare name in the query's own text that it reads as a
    // function call, as the name and its position in the text, until called again with nulls. The outermost
    // optimise() call clears both lists on entry, so they describe the last query optimised. clear() leaves
    // the sink as it is: the caller that arms it disarms it.
    void setBareNoArgCallSink(@Nullable ObjList<String> names, @Nullable IntList positions) {
        this.bareNoArgCallNames = names;
        this.bareNoArgCallPositions = positions;
    }

    /**
     * Makes the next optimise() keep the ORDER BY of every model outside the sub-queries of expressions, or not, and
     * forgets whether an earlier one dropped one, see {@link #isOrderByCleared()}. A query that places a SELECT on a
     * side of a join other than the first gets such a plan of the SELECT: only the first side has its order optimised,
     * see pushDownOrderByAdviceToJoinModels(). It compiles a sub-query of an expression as a query of its own, which
     * keeps only the ORDER BY the sub-query needs.
     */
    void setOrderByKept(boolean isOrderByKept) {
        this.isOrderByKept = isOrderByKept;
        this.isOrderByCleared = false;
    }

    void setPendingExpiryReadVersions(IntLongHashMap pendingExpiryReadVersions) {
        this.pendingExpiryReadVersions = pendingExpiryReadVersions;
    }

    /**
     * Sets where preparePivotForSelectSubquery() records the values each PIVOT IN sub-query of the next
     * optimise() returns, or null to record none.
     */
    void setPivotInValueRecorder(@Nullable SqlUtil.ViewCompileRecord pivotInValueRecorder) {
        this.pivotInValueRecorder = pivotInValueRecorder;
    }

    /**
     * Sets where preparePivotForSelectSubquery() takes the values of the PIVOT IN sub-queries of the next
     * optimise() from, in the order a compile of the same SELECT recorded them, see
     * {@link #setPivotInValueRecorder}, instead of running them again, or null to run them.
     */
    void setPivotInValueSource(@Nullable SqlUtil.ViewCompileRecord pivotInValueSource) {
        this.pivotInValueSource = pivotInValueSource;
    }

    /**
     * Makes the next optimise() of a query that counts the rows of the SELECT of a view give no column of a
     * projection to a sub-query, CTE or view only the projection gives columns, the only source of a FROM clause
     * or one it joins without a key, such as with a CROSS JOIN, or an ASOF, LT or SPLICE JOIN without ON, when a
     * read of the view can leave the sub-query without columns: the read names only outputs whose columns do not
     * need it, see recordWithheldJoinOrigins(). A join condition, a filter of the view or an ORDER BY still gives it
     * the columns they name. Such a read gets a
     * plan that computes every column of the sub-query, so the dependencies of the view collect the columns of
     * such a plan too, see {@code SqlCompilerImpl.collectOtherReadDependencies()}. A sub-query every read
     * of the view gives columns keeps only the columns the outputs name, as in every read of the view. The mode
     * applies to the propagation of the columns of the query: the sub-queries optimise() compiles on the way
     * compile as any query does. Nothing generates the model.
     */
    void setSubQueryKeptWhole(boolean isSubQueryKeptWhole) {
        this.isSubQueryKeptWhole = isSubQueryKeptWhole;
    }

    void validateUpdateColumns(
            IQueryModel updateQueryModel, TableRecordMetadata metadata, SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        try {
            literalCollectorANames.clear();
            tempIntList.clear(metadata.getColumnCount());
            tempIntList.setPos(metadata.getColumnCount());
            int timestampIndex = metadata.getTimestampIndex();
            int updateSetColumnCount = updateQueryModel.getUpdateExpressions().size();
            for (int i = 0; i < updateSetColumnCount; i++) {
                // SET left hand side expressions are stored in top level UPDATE QueryModel
                ExpressionNode columnExpression = updateQueryModel.getUpdateExpressions().get(i);
                int position = columnExpression.position;
                int columnIndex = metadata.getColumnIndexQuiet(columnExpression.token);

                // SET right hand side expressions are stored in the Nested SELECT IQueryModel as columns
                QueryColumn queryColumn = updateQueryModel.getNestedModel().getColumns().get(i);
                if (columnIndex < 0) {
                    throw SqlException.invalidColumn(position, queryColumn.getName());
                }
                if (columnIndex == timestampIndex) {
                    throw SqlException.$(position, "Designated timestamp column cannot be updated");
                }
                if (tempIntList.getQuick(columnIndex) == 1) {
                    throw SqlException.$(position, "Duplicate column ").put(queryColumn.getName()).put(" in SET clause");
                }

                // When column name case does not match table column name in left side of SET
                // for example if table "tbl" column name is "Col" but update uses
                // UPDATE tbl SET coL = 1
                // we need to replace to match metadata name exactly
                CharSequence exactColName = metadata.getColumnName(columnIndex);
                queryColumn.of(exactColName, queryColumn.getAst());
                tempIntList.set(columnIndex, 1);
                literalCollectorANames.add(exactColName);

                ExpressionNode rhs = queryColumn.getAst();
                if (rhs.type == FUNCTION) {
                    if (functionParser.getFunctionFactoryCache().isGroupBy(rhs.token)) {
                        throw SqlException.$(rhs.position, "Unsupported function in SET clause");
                    }
                }
            }

            TableToken tableToken = metadata.getTableToken();
            sqlExecutionContext.getSecurityContext().authorizeTableUpdate(tableToken, literalCollectorANames);

            if (!sqlExecutionContext.isWalApplication() && !Chars.equalsIgnoreCase(tableToken.getTableName(), updateQueryModel.getTableName())) {
                // Table renamed
                throw TableReferenceOutOfDateException.of(updateQueryModel.getTableName());
            }
            updateQueryModel.setUpdateTableToken(tableToken);
            authorizeUpdate(updateQueryModel, tableToken);
        } catch (EntryLockedException e) {
            throw SqlException.position(updateQueryModel.getModelPosition()).put("table is locked: ").put(tableLookupSequence);
        } catch (CairoException e) {
            if (e.isAuthorizationError()) {
                throw e;
            }
            throw SqlException.position(updateQueryModel.getModelPosition()).put(e);
        }
    }

    // A set of the outputs of the view a column serves, made for that column by recordKeptWholeOrigins(), which adds
    // to it in place.
    private static final class KeptWholeOrigins extends IntHashSet {
        // Whether the set serves only the column it was made for. Whoever takes the set from the column shares it, see
        // recordedKeptWholeOrigins().
        private boolean isOwned;
    }

    private static class LiteralCheckingVisitor implements PostOrderTreeTraversalAlgo.Visitor {
        private LowerCaseCharSequenceObjHashMap<QueryColumn> nameTypeMap;

        @Override
        public void visit(ExpressionNode node) {
            if (node.type == LITERAL) {
                final int len = node.token.length();
                // a dot inside a quoted identifier ("key.dot", "t.q".s) is not a qualifier separator;
                // split the same way LiteralRewritingVisitor does, or the pre-validated lookup misses
                final int dot = Chars.indexOfLastUnquoted(node.token, '.');
                int index = nameTypeMap.keyIndex(node.token, dot + 1, len);
                // these columns are pre-validated
                assert index < 0;
                if (nameTypeMap.valueAt(index).getAst().type != LITERAL) {
                    throw NonLiteralException.INSTANCE;
                }
            }
        }

        PostOrderTreeTraversalAlgo.Visitor of(LowerCaseCharSequenceObjHashMap<QueryColumn> nameTypeMap) {
            this.nameTypeMap = nameTypeMap;
            return this;
        }
    }

    private static class LiteralRewritingVisitor implements PostOrderTreeTraversalAlgo.Visitor {
        private LowerCaseCharSequenceObjHashMap<CharSequence> aliasToColumnMap;

        @Override
        public void visit(ExpressionNode node) {
            if (node.type == LITERAL) {
                int dot = Chars.indexOfLastUnquoted(node.token, '.');
                int index = dot == -1 ? aliasToColumnMap.keyIndex(node.token) : aliasToColumnMap.keyIndex(node.token, dot + 1, node.token.length());
                // we have table column hit when alias is not found
                // in this case expression rewrite is unnecessary
                if (index < 0) {
                    CharSequence column = aliasToColumnMap.valueAtQuick(index);
                    assert column != null;
                    // it is also unnecessary to rewrite literal if target value is the same
                    if (!Chars.equals(node.token, column)) {
                        node.token = column;
                    }
                }
            }
        }

        PostOrderTreeTraversalAlgo.Visitor of(LowerCaseCharSequenceObjHashMap<CharSequence> aliasToColumnMap) {
            this.aliasToColumnMap = aliasToColumnMap;
            return this;
        }
    }

    private static class NonLiteralException extends RuntimeException {
        private static final NonLiteralException INSTANCE = new NonLiteralException();
    }

    /**
     * One reservation namespace of the SUBSAMPLE wildcard mirror: the aliases already assigned at
     * this projection level, the dedup sequence counters that go with them, and the aliases this
     * level exports into an enclosing wildcard, in expansion order. Pooled per nesting depth in
     * {@link #subsampleNameScopes}.
     */
    private static final class SubsampleNameScope implements Mutable {
        private final LowerCaseCharSequenceIntHashMap aliasSequenceMap = new LowerCaseCharSequenceIntHashMap();
        private final ObjList<CharSequence> exportedNames = new ObjList<>();
        private final LowerCaseCharSequenceHashSet reservedAliases = new LowerCaseCharSequenceHashSet();

        @Override
        public void clear() {
            aliasSequenceMap.clear();
            exportedNames.clear();
            reservedAliases.clear();
        }
    }

    /**
     * Analyzes the given node for being a trivial expression. A trivial expression is a single column
     * with any number of arithmetical operations and constants.
     * <p>
     * Examples:
     * <pre>
     *   id + 1
     *   id / 2 + 1
     *   42 * id - 10001
     * </pre>
     */
    private static class TrivialExpressionVisitor implements PostOrderTreeTraversalAlgo.Visitor, Mutable {
        private ExpressionNode columnNode;
        private boolean trivial = true;

        @Override
        public void clear() {
            trivial = true;
            columnNode = null;
        }

        public ExpressionNode getColumnNode() {
            return columnNode;
        }

        public boolean isTrivial() {
            return trivial;
        }

        @Override
        public void visit(ExpressionNode node) {
            switch (node.type) {
                case CONSTANT:
                    return; // trivial expression may have any number of constants
                case LITERAL:
                    if (columnNode == null) {
                        columnNode = node;
                        return; // so far, we've only seen a single column literal
                    }
                    break;
                case OPERATION:
                    if (node.token.length() == 1) {
                        char op = node.token.charAt(0);
                        switch (op) {
                            case '/':
                            case '*':
                            case '%':
                                if (node.paramCount == 2) {
                                    return; // arithmetical operations are fine
                                }
                                break;
                            case '-':
                            case '+':
                                if (node.paramCount == 1 || node.paramCount == 2) {
                                    return; // +number/-number expressions and arithmetical operations are fine
                                }
                                break;
                        }
                    }
                    break;
            }
            // we've seen something that makes the expression non-trivial
            trivial = false;
        }
    }

    private class ColumnPrefixEraser implements PostOrderTreeTraversalAlgo.Visitor {

        @Override
        public void visit(ExpressionNode node) {
            switch (node.type) {
                case FUNCTION:
                case OPERATION:
                case SET_OPERATION:
                    if (node.paramCount < 3) {
                        node.lhs = rewrite(node.lhs);
                        node.rhs = rewrite(node.rhs);
                    } else {
                        for (int i = 0, n = node.paramCount; i < n; i++) {
                            node.args.setQuick(i, rewrite(node.args.getQuick(i)));
                        }
                    }
                    break;
                default:
                    break;
            }
        }

        private ExpressionNode rewrite(ExpressionNode node) {
            if (node != null && node.type == LITERAL) {
                final int dot = Chars.indexOfLastUnquoted(node.token, '.');
                if (dot != -1) {
                    return nextLiteral(node.token.subSequence(dot + 1, node.token.length()), node.position);
                }
            }
            return node;
        }
    }

    private class LiteralCollector implements PostOrderTreeTraversalAlgo.Visitor {
        private int functionCount;
        private IntHashSet indexes;
        private IQueryModel model;
        private ObjList<CharSequence> names;
        private int nullCount;

        @Override
        public void visit(ExpressionNode node) throws SqlException {
            switch (node.type) {
                case LITERAL:
                    int dot = Chars.indexOfLastUnquoted(node.token, '.');
                    CharSequence name = dot == -1 ? node.token : node.token.subSequence(dot + 1, node.token.length());
                    indexes.add(validateColumnAndGetModelIndex(model, null, node.token, dot, node.position, false));
                    if (names != null) {
                        names.add(name);
                    }
                    break;
                case CONSTANT:
                    if (nullConstants.contains(node.token)) {
                        nullCount++;
                    }
                    break;
                case FUNCTION:
                case OPERATION:
                    functionCount++;
                    break;
                default:
                    break;
            }
        }

        private PostOrderTreeTraversalAlgo.Visitor lhs() {
            indexes = literalCollectorAIndexes;
            names = literalCollectorANames;
            return this;
        }

        private void resetCounts() {
            nullCount = 0;
            functionCount = 0;
        }

        private PostOrderTreeTraversalAlgo.Visitor rhs() {
            indexes = literalCollectorBIndexes;
            names = literalCollectorBNames;
            return this;
        }

        private PostOrderTreeTraversalAlgo.Visitor to(IntHashSet indexes) {
            this.indexes = indexes;
            this.names = null;
            return this;
        }

        private void withModel(IQueryModel model) {
            this.model = model;
        }
    }

    static {
        notOps.put("not", NOT_OP_NOT);
        notOps.put("and", NOT_OP_AND);
        notOps.put("or", NOT_OP_OR);
        notOps.put(">", NOT_OP_GREATER);
        notOps.put(">=", NOT_OP_GREATER_EQ);
        notOps.put("<", NOT_OP_LESS);
        notOps.put("<=", NOT_OP_LESS_EQ);
        notOps.put("=", NOT_OP_EQUAL);
        notOps.put("!=", NOT_OP_NOT_EQ);
        notOps.put("<>", NOT_OP_NOT_EQ);

        joinBarriers = new IntHashSet();
        joinBarriers.add(IQueryModel.JOIN_LEFT_OUTER);
        joinBarriers.add(IQueryModel.JOIN_RIGHT_OUTER);
        joinBarriers.add(IQueryModel.JOIN_FULL_OUTER);
        joinBarriers.add(IQueryModel.JOIN_CROSS_LEFT);
        joinBarriers.add(IQueryModel.JOIN_CROSS_RIGHT);
        joinBarriers.add(IQueryModel.JOIN_CROSS_FULL);
        joinBarriers.add(IQueryModel.JOIN_ASOF);
        joinBarriers.add(IQueryModel.JOIN_SPLICE);
        joinBarriers.add(IQueryModel.JOIN_LT);
        joinBarriers.add(IQueryModel.JOIN_WINDOW);
        joinBarriers.add(IQueryModel.JOIN_HORIZON);
        joinBarriers.add(JOIN_UNNEST);
        joinBarriers.add(IQueryModel.JOIN_LATERAL_INNER);
        joinBarriers.add(IQueryModel.JOIN_LATERAL_LEFT);
        joinBarriers.add(IQueryModel.JOIN_LATERAL_CROSS);

        joinFilterBarriers = new IntHashSet();
        joinFilterBarriers.add(IQueryModel.JOIN_WINDOW);
        joinFilterBarriers.add(IQueryModel.JOIN_HORIZON);

        nullConstants.add("null");
        nullConstants.add("NaN");

        joinOps.put("=", JOIN_OP_EQUAL);
        joinOps.put("and", JOIN_OP_AND);
        joinOps.put("or", JOIN_OP_OR);
        joinOps.put("~", JOIN_OP_REGEX);

        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_CHOOSE);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_NONE);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_DISTINCT);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_VIRTUAL);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_WINDOW);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_GROUP_BY);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_WINDOW_JOIN);
        flexColumnModelTypes.add(IQueryModel.SELECT_MODEL_HORIZON_JOIN);
    }

    static {
        limitTypes.add(ColumnType.LONG);
        limitTypes.add(ColumnType.BYTE);
        limitTypes.add(ColumnType.SHORT);
        limitTypes.add(ColumnType.INT);
    }

    static {
        fixedSizeStateGroupByFunctions.add("avg");
        fixedSizeStateGroupByFunctions.add("count");
        fixedSizeStateGroupByFunctions.add("first");
        fixedSizeStateGroupByFunctions.add("first_not_null");
        fixedSizeStateGroupByFunctions.add("ksum");
        fixedSizeStateGroupByFunctions.add("last");
        fixedSizeStateGroupByFunctions.add("last_not_null");
        fixedSizeStateGroupByFunctions.add("max");
        fixedSizeStateGroupByFunctions.add("min");
        fixedSizeStateGroupByFunctions.add("nsum");
        fixedSizeStateGroupByFunctions.add("sum");
    }

    static {
        orderedGroupByFunctions = new LowerCaseAsciiCharSequenceHashSet();
        orderedGroupByFunctions.add("first");
        orderedGroupByFunctions.add("first_not_null");
        orderedGroupByFunctions.add("last");
        orderedGroupByFunctions.add("last_not_null");
    }
}
