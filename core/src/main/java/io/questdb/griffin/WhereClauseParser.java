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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.functions.AbstractGeoHashFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.model.AliasTranslator;
import io.questdb.griffin.model.DateExpressionEvaluator;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.griffin.model.IntrinsicModel;
import io.questdb.griffin.model.QueryModelGenerationState;
import io.questdb.griffin.model.ScalarSubQueryCompileCache;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.griffin.model.TimestampMonotonicInverter;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjStack;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.FlyweightCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.ArrayDeque;

import static io.questdb.griffin.SqlKeywords.*;

/**
 * Extracts most important predicates from where clause :
 * - designated timestamp expressions to use for interval scan
 * - indexed symbol column expressions to use for index scan
 **/
public final class WhereClauseParser implements Mutable {
    // Resolution outcomes for a single scalar bound of a monotonic-timestamp predicate.
    private static final int BOUND_CONST = 0;
    private static final int BOUND_EMPTY = 1;
    private static final int BOUND_FAIL = 2;
    private static final int BOUND_FALSE = 3;
    private static final int BOUND_FUNC = 4;
    // Branch classification outcomes for recursive timestamp AND/OR extraction.
    private static final int BRANCH_EMPTY_EXACT = 1;
    private static final int BRANCH_EMPTY_INEXACT = 2;
    private static final int BRANCH_EXACT = 3;
    private static final int BRANCH_SUPERSET = 4;
    private static final int BRANCH_TAUTOLOGY_EXACT = 5;
    private static final int BRANCH_UNCONSTRAINED = 0;
    // Internal optimization marker for timestamp predicates pushed through dateadd transforms.
    // and_offset(predicate, unit, offset) wraps predicates that need offset adjustment.
    // This is NOT a user-facing function - it's injected by SqlOptimiser during predicate pushdown.
    private static final int INTRINSIC_OP_AND_OFFSET = 10;
    private static final int INTRINSIC_OP_BETWEEN = 9;
    private static final int INTRINSIC_OP_EQUAL = 6;
    private static final int INTRINSIC_OP_GREATER = 2;
    private static final int INTRINSIC_OP_GREATER_EQ = 3;
    private static final int INTRINSIC_OP_IN = 1;
    private static final int INTRINSIC_OP_LESS = 4;
    private static final int INTRINSIC_OP_LESS_EQ = 5;
    private static final int INTRINSIC_OP_NOT = 8;
    private static final int INTRINSIC_OP_NOT_EQ = 7;
    private static final int MAX_OR_TREE_DEPTH = 64;
    private static final int MAX_RETAINED_MODELS = 64;
    private static final int MAX_RETAINED_SCRATCH_CAPACITY = 1024;
    // Ceiling on how deeply speculative scalar sub-query bound compiles may nest.
    // <p>
    // A declined speculation no longer costs a second compile - the compiled sub-query is handed to
    // the residual filter through ScalarSubQueryCompileCache - so compile work is already linear in
    // the nesting depth. This cap is the backstop for that guarantee, not the mechanism behind it:
    // reuse serves one consumer, so any predicate that is genuinely compiled more than once (a
    // per-worker filter clone finding the slot already claimed) would fall back to generating its
    // own copy, and were that ever to happen on a nested chain the old doubling would reappear as
    // T(k) = 2*T(k+1) = O(2^D). Nothing in code generation tests the circuit breaker (all trip tests
    // sit on row-iteration paths) and neither SqlParser nor ExpressionParser caps nesting, so an
    // uncancellable exponential compile is worth a hard ceiling even when it should be unreachable.
    // Past this depth pruning is simply not attempted, which bounds the worst case at 2^MAX.
    // <p>
    // Declining is always semantically safe: it is the same fallback the stability gate below uses,
    // and the residual filter remains the single source of truth. Only the pruning optimization is
    // lost, and only for bounds nested deeper than any realistic query.
    private static final int MAX_SPECULATIVE_SCALAR_BOUND_DEPTH = 4;
    private static final int NODE_SEARCH_STACK_SHRINK_THRESHOLD = 64;
    private static final int REBUILD_AND_OFFSET_ITERATIVE_DEPTH = 64;
    private static final CharSequenceIntHashMap intrinsicOps = new CharSequenceIntHashMap();
    private final ObjectPool<FlyweightCharSequence> csPool = new ObjectPool<>(FlyweightCharSequence.FACTORY, 64);
    // Slots holding sub-query compiles parked for a declined bound's residual filter. Owned here and
    // released when the enclosing generation completes.
    private final ObjList<ScalarSubQueryCompileCache> scalarBoundCompileCaches = new ObjList<>();
    // Holds the WHERE clauses saved around a speculative scalar sub-query compile. Cleared only in
    // clear(), i.e. at a top-level compilation boundary, so a saved clause handed back to a model
    // stays valid for the whole compilation, exactly like the compiler's own expression node pool.
    private final ObjectPool<ExpressionNode> exprNodePool = new ObjectPool<>(ExpressionNode.FACTORY, 8);
    private final Interval intervalScratch = new Interval();
    private final StringSink intervalSink = new StringSink();
    private final ObjList<ExpressionNode> keyExclNodes = new ObjList<>();
    private final ObjList<ExpressionNode> keyNodes = new ObjList<>();
    private final ObjectPool<IntrinsicModel> models = new ObjectPool<>(IntrinsicModel.FACTORY, 4);
    private final ObjStack<ExpressionNode> nodeSearchStack = new ObjStack<>();
    private final IntList nodeSearchState = new IntList();
    // FunctionParser compiles scalar subqueries through the owning SqlCodeGenerator, which can re-enter extract().
    // Each recursion level borrows one snapshot so the nested traversal cannot overwrite its suspended parent.
    private final ObjList<SavedState> savedStates = new ObjList<>();
    private final ObjList<ScalarSubQueryTimestampFunction> sharedBoundFuncs = new ObjList<>();
    private final ObjList<ExpressionNode> sharedBoundNodes = new ObjList<>();
    private final ArrayDeque<ExpressionNode> stack = new ArrayDeque<>();
    private final LongList tempInIntervals = new LongList();
    private final LongList tempInvertedIntervals = new LongList();
    private final CharSequenceHashSet tempK = new CharSequenceHashSet();
    private final IntList tempKeyExcludedValuePos = new IntList();
    // expression node types (literal, bind var, etc.) of excluded keys used  when comparing values and generating functions
    private final IntList tempKeyExcludedValueType = new IntList();
    // assumption: either tempKeyExcludedValues or tempKeyValues has to be empty, otherwise sql code generator will produce wrong factory
    private final CharSequenceHashSet tempKeyExcludedValues = new CharSequenceHashSet();
    private final IntList tempKeyValuePos = new IntList();
    // expression node types (literal, bind var, etc.) of tempKeys used  when comparing values
    private final IntList tempKeyValueType = new IntList();
    private final CharSequenceHashSet tempKeyValues = new CharSequenceHashSet();
    private final CharSequenceHashSet tempKeys = new CharSequenceHashSet();
    private final ObjList<MonotonicTimestampFunction> tempMonotonicChain = new ObjList<>();
    private final ObjList<ExpressionNode> tempNodes = new ObjList<>();
    private final IntList tempP = new IntList();
    private final IntList tempPos = new IntList();
    private final IntList tempT = new IntList();
    private final IntList tempType = new IntList();
    private boolean allKeyExcludedValuesAreKnown = true;
    private boolean allKeyValuesAreKnown = true;
    // Query-lifetime node pool passed in by the caller (the compiler's sqlNodePool). Used to rebuild
    // a residual dateadd predicate when an and_offset pushdown cannot be fully represented. The nodes
    // it produces are spliced into the query model's where-clause AST, so they must be allocated from
    // the same pool that owns that AST rather than a parser-local pool cleared on the next pass.
    private ObjectPool<ExpressionNode> expressionNodePool;
    private ObjList<ExpressionNode> flattenStack = new ObjList<>();
    private boolean hasAndOffsetInOr;
    private boolean hasOversizedScratch;
    private boolean isConstFunction;
    // True while analyzeAndOffset is descending into its wrapped predicate, so a NESTED and_offset
    // knows its shift does not sit on the designated timestamp itself. moveWhereInsideSubQueries
    // wraps once per annotated model, and the last wrap applied - the innermost model's - ends up
    // outermost, so only the outermost node shifts the raw column. An inner node's input is that
    // node's output, which can exceed the driver's designated-timestamp ceiling by the accumulated
    // shifts; the wrap guard must fall back to Long.MAX_VALUE there. Mirrors
    // MonotonicTimestampFunction.shiftInputCeiling, which asks the same question of a function chain.
    private boolean isInsideAndOffset;
    // True while analyzing a scan-filter copy (scanFilterCopyKind != SCAN_FILTER_COPY_NONE) so
    // runtime-constant or scalar-subquery timestamp bounds that can throw at cursor open stay in
    // the residual filter and obey left-to-right AND short-circuiting.
    private boolean isScanFilterCopy;
    private boolean isTimestampOnly;
    private ScalarSubQueryTimestampFunction lastBetweenSharedFunc;
    private boolean noIndex;
    private ObjList<ExpressionNode> orTreeNodes = new ObjList<>();
    private CharSequence preferredKeyColumn;
    private int reentryDepth;
    private long resolvedBoundConst;
    private Function resolvedBoundFunc;
    // Nesting depth of speculative scalar sub-query bound compiles that led to this parser, and
    // whether this parser has already spent a speculative compile on the model it is parsing. Each
    // generation depth gets its own parser instance, so SqlCodeGenerator seeds the child from its
    // parent when it borrows one. The flag is sticky for the whole generation on purpose: once a
    // bound here has been speculatively compiled, the residual re-compile of that same sub-query is
    // the second half of the doubling and has to be charged for too, otherwise the budget resets on
    // every residual descent and the blow-up merely drops from O(2^D) to O(D^MAX).
    private int scalarBoundDepth;
    private boolean scalarBoundSpeculated;
    private CharSequence timestamp;
    private ObjList<Function> tmpFunctions = new ObjList<>();
    private boolean useIndexedSymbolFilters = true;

    @Override
    public void clear() {
        freeBorrowedModels();
        if (models.getCapacity() > MAX_RETAINED_MODELS) {
            models.resetCapacity();
        }
        freeScalarBoundCompileCaches();
        csPool.clear();
        exprNodePool.clear();
        clearTransientState();
        if (hasOversizedScratch) {
            flattenStack = new ObjList<>();
            orTreeNodes = new ObjList<>();
            tmpFunctions = new ObjList<>();
            hasOversizedScratch = false;
        }
        reentryDepth = 0;
        scalarBoundDepth = 0;
        for (int i = 0, n = savedStates.size(); i < n; i++) {
            savedStates.getQuick(i).clear();
        }
    }

    @TestOnly
    public int getModelsPoolCapacityForTesting() {
        return models.getCapacity();
    }

    /**
     * Depth to seed a parser borrowed for a nested generation with: one deeper than this parser
     * when the nested generation was triggered by a speculative scalar sub-query bound compile,
     * otherwise unchanged, so ordinary sub-select nesting never consumes the speculation budget.
     */
    int childScalarBoundDepth() {
        return scalarBoundSpeculated ? scalarBoundDepth + 1 : scalarBoundDepth;
    }

    void setScalarBoundDepth(int scalarBoundDepth) {
        this.scalarBoundDepth = scalarBoundDepth;
    }

    /**
     * Releases any speculative sub-query compile that no residual filter claimed. Called when the
     * generation that produced them finishes, which is the point at which an unclaimed entry is
     * provably garbage: the residual filter is compiled inside that same generation.
     */
    void freeScalarBoundCompileCaches() {
        for (int i = 0, n = scalarBoundCompileCaches.size(); i < n; i++) {
            scalarBoundCompileCaches.getQuick(i).free();
        }
        scalarBoundCompileCaches.clear();
    }

    void clearTransientState() {
        scalarBoundSpeculated = false;
        stack.clear();
        clearNodeSearchStack();
        flattenStack.clear();
        keyNodes.clear();
        keyExclNodes.clear();
        orTreeNodes.clear();
        sharedBoundFuncs.clear();
        sharedBoundNodes.clear();
        tempNodes.clear();
        tempMonotonicChain.clear();
        clearBoundedLongList(tempInIntervals);
        clearBoundedLongList(tempInvertedIntervals);
        tempKeys.clear();
        clearBoundedIntList(tempPos);
        tempType.clear();
        tempK.clear();
        tempP.clear();
        tempT.clear();
        tmpFunctions.clear();
        clearKeys();
        clearExcludedKeys();
        timestamp = null;
        isTimestampOnly = false;
        hasAndOffsetInOr = false;
        lastBetweenSharedFunc = null;
        preferredKeyColumn = null;
        expressionNodePool = null;
        isInsideAndOffset = false;
        isScanFilterCopy = false;
        resolvedBoundFunc = null;
        allKeyValuesAreKnown = true;
        allKeyExcludedValuesAreKnown = true;
        useIndexedSymbolFilters = true;
    }

    public IntrinsicModel extract(
            @NotNull AliasTranslator translator,
            ExpressionNode node,
            @NotNull RecordMetadata m,
            CharSequence preferredKeyColumn,
            int timestampIndex,
            @NotNull FunctionParser functionParser,
            @NotNull RecordMetadata metadata,
            @NotNull SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            @Nullable TableReader reader,
            boolean noIndex,
            @NotNull ObjectPool<ExpressionNode> expressionNodePool
    ) throws SqlException {
        final int depth = reentryDepth++;
        SavedState saved = null;
        Throwable failure = null;
        try {
            if (depth > 0) {
                while (savedStates.size() < depth) {
                    savedStates.add(new SavedState());
                }
                final SavedState candidate = savedStates.getQuick(depth - 1);
                saveStateInto(candidate);
                saved = candidate;
                clearTransientState();
            }
            return extract0(
                    translator,
                    node,
                    m,
                    preferredKeyColumn,
                    timestampIndex,
                    functionParser,
                    metadata,
                    executionContext,
                    isKeyColumnSuppressed,
                    reader,
                    noIndex,
                    expressionNodePool
            );
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            try {
                if (saved != null) {
                    restoreStateFrom(saved);
                }
            } catch (RuntimeException | Error restoreFailure) {
                if (failure != null) {
                    failure.addSuppressed(restoreFailure);
                } else {
                    throw restoreFailure;
                }
            } finally {
                reentryDepth--;
            }
        }
    }

    private IntrinsicModel extract0(
            @NotNull AliasTranslator translator,
            ExpressionNode node,
            @NotNull RecordMetadata m,
            CharSequence preferredKeyColumn,
            int timestampIndex,
            @NotNull FunctionParser functionParser,
            @NotNull RecordMetadata metadata,
            @NotNull SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            @Nullable TableReader reader,
            boolean noIndex,
            @NotNull ObjectPool<ExpressionNode> expressionNodePool
    ) throws SqlException {
        clearKeys();
        clearExcludedKeys();
        sharedBoundFuncs.clear();
        sharedBoundNodes.clear();

        this.timestamp = timestampIndex < 0 ? null : m.getColumnName(timestampIndex);
        this.noIndex = noIndex;
        this.preferredKeyColumn = preferredKeyColumn;
        this.expressionNodePool = expressionNodePool;
        // Live view base SELECT compilation suppresses indexed-symbol key extraction so the
        // planner emits a plain FilteredRecordCursorFactory shape that the incremental refresh
        // path already handles. Without this, an indexed-symbol equality predicate would push
        // the filter into a SymbolIndexFilteredRowCursorFactory whose Function is invisible to
        // the live view refresh, causing filtered rows to slip through.
        this.useIndexedSymbolFilters = !executionContext.isLiveViewCompile();

        IntrinsicModel model = models.next();
        int timestampType = timestampTypeOf(m, reader);
        model.of(timestampType, partitionByOf(reader), executionContext.getCairoEngine().getConfiguration());
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        try {

            // pre-order iterative tree traversal
            // see: http://en.wikipedia.org/wiki/Tree_traversal

            if (removeAndIntrinsics(
                    timestampDriver,
                    translator,
                    model,
                    node,
                    m,
                    functionParser,
                    metadata,
                    executionContext,
                    isKeyColumnSuppressed, reader)) {
                reconcileSharedBounds(model);
                createKeyValueBindVariables(model, functionParser, executionContext);
                return model;
            }

            ExpressionNode root = node;
            stack.clear();
            while (!stack.isEmpty() || node != null) {
                if (node != null) {
                    // tokenless nodes (e.g. sub-queries used as boolean predicates) are not
                    // intrinsic candidates; fall through to the poll branch so they stay in
                    // the residual filter, as does a column whose name spells "and"
                    if (node.token != null && node.type != ExpressionNode.LITERAL && isAndKeyword(node.token)) {
                        if (!removeAndIntrinsics(
                                timestampDriver,
                                translator,
                                model,
                                node.rhs,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                isKeyColumnSuppressed,
                                reader)) {
                            if (isOrOperator(node.rhs)) {
                                tryExtractOrTimestampIntrinsics(
                                        timestampDriver,
                                        translator,
                                        model,
                                        node.rhs,
                                        m,
                                        functionParser,
                                        metadata,
                                        executionContext,
                                        reader
                                );
                            } else {
                                stack.push(node.rhs);
                            }
                        }
                        if (removeAndIntrinsics(
                                timestampDriver,
                                translator,
                                model,
                                node.lhs,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                isKeyColumnSuppressed,
                                reader)) {
                            node = null;
                        } else if (isOrOperator(node.lhs)) {
                            tryExtractOrTimestampIntrinsics(
                                    timestampDriver,
                                    translator,
                                    model,
                                    node.lhs,
                                    m,
                                    functionParser,
                                    metadata,
                                    executionContext,
                                    reader
                            );
                            node = null;
                        } else {
                            node = node.lhs;
                        }
                    } else if (isOrOperator(node)) {
                        tryExtractOrTimestampIntrinsics(
                                timestampDriver,
                                translator,
                                model,
                                node,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                reader
                        );
                        node = stack.poll();
                    } else {
                        node = stack.poll();
                    }
                } else {
                    node = stack.poll();
                }
            }
            applyKeyExclusions(translator, functionParser, metadata, executionContext, model);
            model.filter = collapseIntrinsicNodes(root, false);
            reconcileSharedBounds(model);
            createKeyValueBindVariables(model, functionParser, executionContext);
            return model;
        } catch (Throwable th) {
            // A conjunct that already handed a runtime-bound function to the model is unwound past by
            // the throw, and nothing else holds a reference to it. Release the model's interval filters
            // on the way out rather than leaving them for whenever the pool hands this slot out again.
            clearSharedBoundHolders(0);
            model.clearIntervalFilters(th);
            throw th;
        }
    }

    /**
     * Frees every {@link IntrinsicModel} borrowed from the pool since the last reset, then resets
     * the pool position. A borrowed model may own a scalar sub-query cursor factory that was
     * transferred into its interval builder but not yet handed downstream via
     * {@code buildIntervalModel()} - for example when a later LATEST BY residual-filter compilation
     * throws mid-generation. {@link IntrinsicModel#clear()} frees such a factory when ownership was
     * not transferred and is a no-op free once it was, so this is safe on both the success and the
     * failure paths. Cleanup is best-effort: a close failure on one model does not stop the others,
     * and the first failure is rethrown with the rest suppressed so a caller unwinding another
     * exception can attach it.
     */
    void freeBorrowedModels() {
        Throwable failure = null;
        for (int i = 0, n = models.getPos(); i < n; i++) {
            try {
                models.peekQuick(i).clear();
            } catch (Throwable th) {
                if (failure == null) {
                    failure = th;
                } else {
                    failure.addSuppressed(th);
                }
            }
        }
        models.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    public IntrinsicModel getEmpty(int timestampType, int partitionBy, CairoConfiguration configuration) {
        IntrinsicModel model = models.next();
        model.of(timestampType, partitionBy, configuration);
        return model;
    }

    private static short adjustComparison(boolean equalsTo, boolean isLo) {
        return equalsTo ? 0 : isLo ? (short) 1 : (short) -1;
    }

    private static boolean canCastToTimestamp(int type) {
        final int typeTag = ColumnType.tagOf(type);
        return typeTag == ColumnType.TIMESTAMP
                || typeTag == ColumnType.DATE
                || typeTag == ColumnType.STRING
                || typeTag == ColumnType.SYMBOL
                || typeTag == ColumnType.INT
                || typeTag == ColumnType.LONG
                || typeTag == ColumnType.VARCHAR;
    }

    private static void checkNodeValid(ExpressionNode node) throws SqlException {
        if (node.lhs == null || node.rhs == null) {
            throw SqlException.$(node.position, "Argument expected");
        }
    }

    private static void copyFromPreservingScanFilterCopy(ExpressionNode target, ExpressionNode source) {
        final byte copyKind = target.scanFilterCopyKind;
        final int copyId = target.scanFilterCopyId;
        final int originId = target.scanFilterOriginId;
        final int originExecPos = target.scanFilterOriginExecPos;
        final boolean isNullExt = target.isNullExtensionFilter;
        final boolean isGuarded = target.isScanFilterCopyGuarded;
        target.copyFrom(source);
        target.scanFilterCopyKind = copyKind;
        target.scanFilterCopyId = copyId;
        target.scanFilterOriginId = originId;
        target.scanFilterOriginExecPos = originExecPos;
        target.isNullExtensionFilter = isNullExt;
        target.isScanFilterCopyGuarded = isGuarded;
    }

    // Returns the token of the first column literal in the tree, or null when the tree has none.
    private static @Nullable CharSequence findLiteralToken(ExpressionNode node) {
        if (node == null) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return node.token;
        }
        CharSequence token = findLiteralToken(node.lhs);
        if (token == null) {
            token = findLiteralToken(node.rhs);
        }
        for (int i = 0, n = node.args.size(); token == null && i < n; i++) {
            token = findLiteralToken(node.args.getQuick(i));
        }
        return token;
    }

    private static long getTimestampFromConstFunction(
            TimestampDriver timestampDriver,
            Function function,
            int functionPosition,
            boolean detectIntervals
    ) throws SqlException {
        int type = function.getType();
        if (ColumnType.isSymbolOrString(type)) {
            CharSequence str = function.getStrA(null);
            return str == null ? Numbers.LONG_NULL : parseStringAsTimestamp(timestampDriver, str, functionPosition, detectIntervals);
        } else if (type == ColumnType.VARCHAR) {
            Utf8Sequence varchar = function.getVarcharA(null);
            return varchar == null
                    ? Numbers.LONG_NULL
                    : parseStringAsTimestamp(timestampDriver, varchar.asAsciiCharSequence(), functionPosition, detectIntervals);
        } else if (ColumnType.tagOf(type) == ColumnType.INT) {
            return Numbers.intToLong(function.getInt(null));
        } else {
            return timestampDriver.from(function.getTimestamp(null), ColumnType.getTimestampType(type));
        }
    }

    private static boolean isFunc(ExpressionNode n) {
        return n.type == ExpressionNode.FUNCTION
                || n.type == ExpressionNode.BIND_VARIABLE
                || n.type == ExpressionNode.OPERATION;
    }

    private static boolean isNonThrowingMonotonicTimestampBound(
            TimestampDriver timestampDriver,
            Function func,
            boolean isFuncNonThrowing
    ) {
        if (!isFuncNonThrowing) {
            return false;
        }
        final int funcType = func.getType();
        if (ColumnType.isTimestamp(funcType)) {
            return !ColumnType.isTimestampNano(timestampDriver.getTimestampType())
                    || !ColumnType.isTimestampMicro(funcType);
        }
        // TimestampMonotonicInverter.resolveBound() reads non-TIMESTAMP bounds via getLong(null),
        // which throws ImplicitCastException on STRING and reads DATE as raw milliseconds.
        return isIntegerType(funcType);
    }

    private static boolean isNonThrowingRuntimeTimestampBound(
            TimestampDriver timestampDriver,
            Function func,
            boolean isFuncNonThrowing
    ) {
        if (!isFuncNonThrowing) {
            return false;
        }
        final int funcType = func.getType();
        if (ColumnType.isString(funcType)) {
            // RuntimeIntervalModel.getTimestamp() catches NumericException for STRING.
            return true;
        }
        if (ColumnType.isTimestamp(funcType)) {
            return !ColumnType.isTimestampNano(timestampDriver.getTimestampType())
                    || !ColumnType.isTimestampMicro(funcType);
        }
        if (funcType == ColumnType.DATE) {
            return !ColumnType.isTimestampNano(timestampDriver.getTimestampType());
        }
        return ColumnType.isInt(funcType) || funcType == ColumnType.LONG;
    }

    private static boolean isAndOperator(@Nullable ExpressionNode n) {
        return n != null && n.token != null && n.type != ExpressionNode.LITERAL && isAndKeyword(n.token);
    }

    private static boolean isOrOperator(@Nullable ExpressionNode n) {
        return n != null && n.token != null && n.type != ExpressionNode.LITERAL && isOrKeyword(n.token);
    }

    private static boolean isIntegerType(int type) {
        final int tag = ColumnType.tagOf(type);
        return tag == ColumnType.BYTE || tag == ColumnType.SHORT || tag == ColumnType.INT || tag == ColumnType.LONG;
    }

    /**
     * Checks if a symbol column with idx index has more distinct values
     * or has higher capacity than the current key column.
     */
    private static boolean isMoreSelective(IntrinsicModel model, RecordMetadata meta, @Nullable TableReader reader, int idx) {
        if (reader == null) {
            // The WAL serialisation compile extracts without a reader, so symbol counts are out of
            // reach. This only picks which indexed symbol drives the scan and that scan is never
            // generated on that path, so keeping the column already chosen is the neutral answer.
            return false;
        }
        SymbolMapReader colReader = reader.getSymbolMapReader(idx);
        SymbolMapReader keyReader = reader.getSymbolMapReader(meta.getColumnIndex(model.keyColumn));
        int colCount = colReader.getSymbolCount();
        int keyCount = keyReader.getSymbolCount();
        return colCount > keyCount
                || (colCount == keyCount && colReader.getSymbolCapacity() > keyReader.getSymbolCapacity());
    }

    private static boolean isBindVariableOfNonKeyType(ExpressionNode node, SqlExecutionContext executionContext) {
        if (node.type != ExpressionNode.BIND_VARIABLE) {
            return false;
        }
        final Function bind = SqlUtil.getBindVariableFunction(executionContext.getBindVariableService(), node.token);
        if (bind == null) {
            return false;
        }
        final int type = bind.getType();
        return !ColumnType.isSymbolOrStringOrVarchar(type) && !ColumnType.isChar(type);
    }

    private static boolean isTypeMismatch(int typeA, int typeB) {
        return (typeA == ExpressionNode.BIND_VARIABLE) != (typeB == ExpressionNode.BIND_VARIABLE);
    }

    private static boolean isUnquotedNonLongConstant(ExpressionNode node) {
        if (node.type != ExpressionNode.CONSTANT || isNullKeyword(node.token) || Chars.isQuoted(node.token)) {
            return false;
        }
        try {
            Numbers.parseLong(node.token);
            return false;
        } catch (NumericException ignored) {
            return true;
        }
    }

    private static boolean nodesEqual(ExpressionNode left, ExpressionNode right) {
        return (left.type == ExpressionNode.LITERAL || left.type == ExpressionNode.CONSTANT)
                && (right.type == ExpressionNode.LITERAL || right.type == ExpressionNode.CONSTANT)
                && Chars.equals(left.token, right.token);
    }

    private static long parseStringAsTimestamp(
            TimestampDriver timestampDriver,
            @Nullable CharSequence str,
            int position,
            boolean detectIntervals
    ) throws SqlException {
        try {
            return timestampDriver.parseFloorLiteral(str);
        } catch (NumericException ignore) {
            if (detectIntervals && str != null) {
                for (int i = 0, lim = str.length(); i < lim; i++) {
                    if (str.charAt(i) == ';') {
                        throw SqlException.$(position, "Not a date, use IN keyword with intervals");
                    }
                }
            }
            throw SqlException.invalidDate(str, position);
        }
    }

    private static long parseTokenAsTimestamp(TimestampDriver timestampDriver, ExpressionNode lo) throws SqlException {
        if (isNullKeyword(lo.token)) {
            return Numbers.LONG_NULL;
        }
        try {
            return Chars.isQuoted(lo.token)
                    ? timestampDriver.parseQuotedLiteral(lo.token)
                    : Numbers.parseLong(lo.token);
        } catch (NumericException ignore) {
            throw SqlException.invalidDate(lo.position);
        }
    }

    /**
     * The partition scheme the extracted intervals will be evaluated against, or
     * {@link PartitionBy#NONE} when there is no reader to ask.
     * <p>
     * A null reader means the WAL serialisation compile, which runs the extraction purely to
     * validate the WHERE clause and drops the model without calling
     * {@link IntrinsicModel#buildIntervalModel()}. The partition scheme reaches nothing else -
     * {@code RuntimeIntervalModelBuilder} stores it and hands it to the model it builds - so the
     * validation run has no use for it.
     */
    private static int partitionByOf(@Nullable TableReader reader) {
        return reader != null ? reader.getPartitionedBy() : PartitionBy.NONE;
    }

    private static void revertNodes(ObjList<ExpressionNode> nodes) {
        for (int n = 0, k = nodes.size(); n < k; n++) {
            nodes.getQuick(n).intrinsicValue = IntrinsicModel.UNDEFINED;
        }
        nodes.clear();
    }

    private void addExcludedValue(ExpressionNode parentNode, ExpressionNode valueNode, CharSequence value) {
        if (tempKeyExcludedValues.add(value)) {
            tempKeyExcludedValuePos.add(valueNode.position);
            tempKeyExcludedValueType.add(valueNode.type);
            allKeyExcludedValuesAreKnown &= (valueNode.type != ExpressionNode.BIND_VARIABLE);
        }
        parentNode.intrinsicValue = IntrinsicModel.TRUE;
        keyExclNodes.add(parentNode);
    }

    // returns false when the value clashes with a collected key of the other kind, e.g. ':id' literal and :id bind variable
    private boolean addTempKey(@Nullable CharSequence value, int position, int type) {
        if (tempKeys.add(value)) {
            tempPos.add(position);
            tempType.add(type);
            return true;
        }
        // a bind variable key is never null
        return value == null || !isTypeMismatch(tempType.getQuick(tempKeys.getListIndexOf(value)), type);
    }

    private void addValue(ExpressionNode parentNode, ExpressionNode valueNode, CharSequence value) {
        if (tempKeyValues.add(value)) {
            tempKeyValuePos.add(valueNode.position);
            tempKeyValueType.add(valueNode.type);
            allKeyValuesAreKnown &= (valueNode.type != ExpressionNode.BIND_VARIABLE);
        }
        parentNode.intrinsicValue = IntrinsicModel.TRUE;
        keyNodes.add(parentNode);
    }

    /**
     * Analyzes an and_offset node, which wraps a timestamp predicate that needs offset adjustment.
     * The and_offset function has the form: and_offset(predicate, unit, offset)
     * where:
     * - predicate is the inner timestamp predicate (e.g., ts in '2022')
     * - unit is the time unit character (e.g., 'h', 'd', 'm')
     * - offset is the offset value to apply (in the given unit)
     *
     * @return true if intervals were extracted and offset applied
     */
    private boolean analyzeAndOffset(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        // and_offset args are stored in reverse order: [offset, unit, predicate]
        // This matches how ExpressionNode.toSink renders function args
        //
        // SqlOptimiser#wrapInAndOffset always builds [CONSTANT int, CONSTANT quoted-char, predicate],
        // so no OPTIMISER-inserted wrapper can take the malformed-shape returns below. They are still
        // reachable, because intrinsicOps dispatches and_offset on its token alone and a user can
        // write one by hand. Those arms deliberately leave the node for the function compiler, which
        // reports "unknown function name: and_offset(...)" - the correct answer for a hand-written
        // call, since and_offset is an internal pseudo-function with no FunctionFactory and no public
        // arity. The leaked-internal-name problem this guards against is the opposite case: a wrapper
        // the optimiser inserted into a query that never mentioned and_offset. Those are well-formed
        // by construction and are rebuilt below, including the unknown-unit arm, whose unit is the one
        // value the optimiser does not validate.
        if (isTimestampOnly) {
            hasAndOffsetInOr = true;
        }
        ObjList<ExpressionNode> args = node.args;
        if (args.size() != 3) {
            return false;
        }

        ExpressionNode predicate = args.getQuick(2);
        ExpressionNode unitNode = args.getQuick(1);
        ExpressionNode offsetNode = args.getQuick(0);

        if (!referencesTimestamp(predicate)) {
            if (node.isOptimiserAndOffset) {
                rebuildStrandedAndOffsets(expressionNodePool, node, timestamp);
                return false;
            }
            if (isTimestampOnly) {
                return false;
            }
            throw SqlException.$(node.position, "unknown function name: ").put(node.token);
        }

        // Parse unit character - must be a constant single-character token
        // Valid forms: 'h' (quoted single char) or h (unquoted single char)
        if (unitNode.type != ExpressionNode.CONSTANT) {
            return false;  // Reject bind variables, columns, etc.
        }
        CharSequence unitToken = unitNode.token;
        if (unitToken == null || unitToken.isEmpty()) {
            return false;  // Reject empty tokens
        }
        char unit;
        int len = unitToken.length();
        if (len == 3 && unitToken.charAt(0) == '\'' && unitToken.charAt(2) == '\'') {
            // Quoted single char: 'h'
            unit = unitToken.charAt(1);
        } else if (len == 1) {
            // Unquoted single char: h
            unit = unitToken.charAt(0);
        } else {
            // Reject multi-char tokens like 'ms', ':v', etc.
            return false;
        }

        // Parse offset value
        int offsetValue;
        try {
            offsetValue = Numbers.parseInt(offsetNode.token);
        } catch (NumericException e) {
            return false;
        }

        // Get the add method for this unit from the timestamp driver
        TimestampDriver.TimestampAddMethod addMethod = timestampDriver.getAddMethod(unit);
        if (addMethod == null) {
            // Unknown unit. SqlOptimiser's parseUnitCharacter accepts any single character, so a
            // unit that dateadd itself rejects still reaches here inside a wrapper. Rebuild the
            // residual instead of bailing with the wrapper intact: the filter paths that compile
            // intrinsicModel.filter directly - indexed symbol, LATEST ON - never run the stranded
            // wrapper rebuild, so they would surface the internal "unknown function name:
            // and_offset" instead of the dateadd error the non-indexed path reports. No temp model
            // exists yet at this point, so there is nothing to free. The rebuilt dateadd carries the
            // bad unit to the function compiler, which reports "invalid time period".
            rebuildAndOffsetResidual(node, predicate, unitToken, -offsetValue);
            return false;
        }

        // Calendar months and years clamp the day of month - addMonths(2022-03-31, -1) and
        // addMonths(2022-03-28, -1) both land on 2022-02-28 - so the shift stops being injective and
        // cannot be inverted by shifting the bounds back. It also stops being MONOTONE: the clamp
        // discards the day but keeps the time of day, so addMonths(2022-03-28T00:00:00.000001, -1)
        // comes out ABOVE addMonths(2022-03-29T00:00:00, -1) even though its input is below. That
        // rules out deciding the clamp by probing a neighbouring tick. Every other unit adds a fixed
        // number of ticks and is a bijection, as is a zero offset. See the merge below for what the
        // non-injective case costs: a widened interval that must stay behind a residual filter.
        final boolean isInjective = offsetValue == 0 || (unit != 'M' && unit != 'y');

        // Create a temporary model to extract intervals from the inner predicate
        IntrinsicModel tempModel = models.next();
        int timestampType = timestampTypeOf(m, reader);
        tempModel.of(timestampType, partitionByOf(reader), executionContext.getCairoEngine().getConfiguration());
        try {
            // Process the inner predicate recursively (including OR/AND subtrees)
            final boolean isNestedAndOffset = isInsideAndOffset;
            final boolean prevIsTimestampOnly = isTimestampOnly;
            final int sharedBoundMark = sharedBoundFuncs.size();
            final int outcome;
            isInsideAndOffset = true;
            isTimestampOnly = true;
            try {
                outcome = extractTimestampSubtree(
                        timestampDriver,
                        translator,
                        tempModel,
                        predicate,
                        m,
                        functionParser,
                        metadata,
                        executionContext,
                        reader,
                        0
                );
            } catch (Throwable th) {
                rollbackSharedBounds(sharedBoundMark);
                tempModel.clearIntervalFilters(th);
                throw th;
            } finally {
                isInsideAndOffset = isNestedAndOffset;
                isTimestampOnly = prevIsTimestampOnly;
            }

            if (outcome == BRANCH_EMPTY_EXACT) {
                rollbackSharedBounds(sharedBoundMark);
                tempModel.clearIntervalFilters();
                model.intersectEmpty();
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }

            if (outcome == BRANCH_TAUTOLOGY_EXACT) {
                rollbackSharedBounds(sharedBoundMark);
                tempModel.clearIntervalFilters();
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }

            if (outcome == BRANCH_EXACT || outcome == BRANCH_SUPERSET) {
                final long shiftInputCeiling = isNestedAndOffset
                        ? Long.MAX_VALUE
                        : timestampDriver.getMaxDesignatedTimestamp();
                if (model.mergeIntervalModelWithAddMethod(tempModel, addMethod, offsetValue, isInjective, shiftInputCeiling)) {
                    // mergeIntervalModelWithAddMethod never transfers dynamic functions into model (it
                    // either merges static intervals or frees tempModel when model is already empty),
                    // so clear any shared holders attached while analysing tempModel.
                    clearSharedBoundHolders(sharedBoundMark);
                    if (outcome == BRANCH_EXACT && isInjective) {
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    }
                    rebuildAndOffsetResidual(node, predicate, unitToken, -offsetValue);
                    return false;
                }
            }

            rollbackSharedBounds(sharedBoundMark);
            tempModel.clearIntervalFilters();
            rebuildAndOffsetResidual(node, predicate, unitToken, -offsetValue);
            return false;
        } finally {
            try {
                tempModel.clear();
            } finally {
                models.release(tempModel);
            }
        }
    }

    private boolean analyzeBetween(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ExpressionNode col = node.args.getLast();
        if (col.type != ExpressionNode.LITERAL) {
            if (referencesTimestamp(col)) {
                return analyzeMonotonicTimestamp(timestampDriver, model, node, col, node.args.getQuick(1), node.args.getQuick(0), true, true, functionParser, metadata, executionContext);
            }
            return false;
        }
        if (isTimestampOnly && !isTimestamp(col)) {
            return false;
        }
        CharSequence column = translator.translateAlias(col.token);
        if (m.getColumnIndexQuiet(column) == -1) {
            throw SqlException.invalidColumn(col.position, col.token);
        }
        return analyzeBetween0(timestampDriver, model, col, node, false, functionParser, metadata, executionContext);
    }

    private boolean analyzeBetween0(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode col,
            ExpressionNode between,
            boolean isNegated,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!isTimestamp(col)) {
            return false;
        }

        ExpressionNode lo = between.args.getQuick(1);
        ExpressionNode hi = between.args.getQuick(0);
        if (isTimestampOnly && isNegated
                && ((lo.type == ExpressionNode.CONSTANT && isNullKeyword(lo.token))
                || (hi.type == ExpressionNode.CONSTANT && isNullKeyword(hi.token)))) {
            // NOT BETWEEN with NULL matches all non-null timestamps ([MIN, MAX]):
            // treat as unconstrained inside OR so the OR declines safely.
            return false;
        }

        Throwable failure = null;
        ScalarSubQueryTimestampFunction loSharedFunc = null;
        ScalarSubQueryTimestampFunction hiSharedFunc = null;
        final boolean hadIntervalsBefore = model.hasIntervalFilters();
        try {
            model.setBetweenNegated(isNegated);
            lastBetweenSharedFunc = null;
            boolean isBetweenTranslated = translateBetweenToTimestampModel(timestampDriver, model, functionParser, metadata, executionContext, lo);
            loSharedFunc = lastBetweenSharedFunc;
            lastBetweenSharedFunc = null;
            if (isBetweenTranslated) {
                isBetweenTranslated = translateBetweenToTimestampModel(timestampDriver, model, functionParser, metadata, executionContext, hi);
                hiSharedFunc = lastBetweenSharedFunc;
                lastBetweenSharedFunc = null;
            }

            if (isBetweenTranslated) {
                if (isTimestampOnly && isNegated && !hadIntervalsBefore && !model.hasIntervalFilters()) {
                    // NOT BETWEEN with a constant-NULL expression (e.g. cast(NULL as timestamp))
                    // matches all non-null timestamps ([MIN, MAX]): decline as unconstrained so
                    // it behaves identically to literal NULL inside OR.
                    return false;
                }
                if (isTimestampOnly && !model.isEmptyIntervalSet()) {
                    if (loSharedFunc != null) {
                        shareScalarSubQueryBound(loSharedFunc, lo);
                    }
                    if (hiSharedFunc != null) {
                        shareScalarSubQueryBound(hiSharedFunc, hi);
                    }
                }
                between.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            // Second endpoint declined while first was a speculative scalar subquery: park the
            // compiled subquery before clearBetweenTempParsing frees the wrapper shell.
            if (loSharedFunc != null) {
                parkDeclinedScalarBound(loSharedFunc.releaseCursorFunction(), lo);
            }
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            lastBetweenSharedFunc = null;
            if (failure != null) {
                model.clearBetweenTempParsing(failure);
            } else {
                model.clearBetweenTempParsing();
            }
        }

        return false;
    }

    private boolean analyzeEquals(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        checkNodeValid(node);
        return analyzeEquals0( // left == right
                timestampDriver,
                translator,
                model,
                node,
                node.lhs,
                node.rhs,
                m,
                functionParser,
                executionContext,
                isKeyColumnSuppressed,
                reader
        )
                ||
                analyzeEquals0( // right == left
                        timestampDriver,
                        translator,
                        model,
                        node,
                        node.rhs,
                        node.lhs,
                        m,
                        functionParser,
                        executionContext,
                        isKeyColumnSuppressed,
                        reader
                );
    }

    private boolean analyzeEquals0(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            ExpressionNode a,
            ExpressionNode b,
            RecordMetadata m,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        if (nodesEqual(a, b)) {
            if (isTimestampOnly) {
                return a.type == ExpressionNode.LITERAL && isTimestamp(a);
            }
            node.intrinsicValue = IntrinsicModel.TRUE;
            return true;
        }

        if (a.type != ExpressionNode.LITERAL && referencesTimestamp(a) && (b.type == ExpressionNode.CONSTANT || isFunc(b))) {
            if (analyzeMonotonicTimestamp(timestampDriver, model, node, a, b, b, true, false, functionParser, m, executionContext)) {
                return true;
            }
        }

        if (a.type == ExpressionNode.LITERAL && (b.type == ExpressionNode.CONSTANT || isFunc(b))) {
            if (isTimestamp(a)) {
                if (b.type == ExpressionNode.CONSTANT) {
                    if (isNullKeyword(b.token)) {
                        if (isTimestampOnly) {
                            model.intersectEmpty();
                            return true;
                        }
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return false;
                    }
                    if (isTimestampOnly && isUnquotedNonLongConstant(b)) {
                        return false;
                    }
                    if (Chars.isQuoted(b.token)) {
                        model.intersectTimestamp(b.token, 1, b.token.length() - 1, b.position);
                    } else {
                        try {
                            final long ts = Numbers.parseLong(b.token);
                            model.intersectIntervals(ts, ts);
                        } catch (NumericException e) {
                            throw SqlException.$(b.position, "invalid timestamp");
                        }
                    }
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                Function func = parseTimestampBoundFunction(functionParser, b, m, executionContext);
                if (func == null) {
                    return false;
                }
                try {
                    if (!checkTimestampBoundFunction(m, executionContext, func, b.position)) {
                        final Function ownedFunc = func;
                        func = null;
                        Misc.free(ownedFunc);
                        return false;
                    }
                    final Function ownedFunc = func;
                    func = null;
                    return analyzeTimestampEqualsFunction(
                            timestampDriver,
                            model,
                            node,
                            ownedFunc,
                            b.position,
                            functionParser.isLastFunctionNonThrowing()
                    );
                } catch (Throwable th) {
                    Misc.free(func, th);
                    throw th;
                }
            } else {
                if (isTimestampOnly) {
                    return false;
                }
                CharSequence columnName = translator.translateAlias(a.token);
                int index = m.getColumnIndexQuiet(columnName);
                if (index == -1) {
                    throw SqlException.invalidColumn(a.position, a.token);
                }

                switch (ColumnType.tagOf(m.getColumnType(index))) {
                    case ColumnType.VARCHAR:
                    case ColumnType.SYMBOL:
                    case ColumnType.STRING:
                    case ColumnType.LONG:
                    case ColumnType.INT:
                        if (isColumnPreferredOrIndexedAndKeyColumnAllowed(columnName, m, isKeyColumnSuppressed)) {
                            CharSequence value = isNullKeyword(b.token) ? null : unquote(b.token);
                            if (Chars.equalsIgnoreCaseNc(columnName, model.keyColumn)) {
                                if (!isCorrectType(b.type) || isBindVariableOfNonKeyType(b, executionContext)) {
                                    node.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }
                                // IN sets can't be merged if either contains a bind variable (even if it's the same),
                                // so we've to push new set to filter
                                if (!allKeyValuesAreKnown || (b.type == ExpressionNode.BIND_VARIABLE && tempKeyValues.size() > 0)) {
                                    node.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }
                                if (b.type == ExpressionNode.FUNCTION) {
                                    CharSequence testValue = getStrFromFunction(functionParser, b, m, executionContext);
                                    if (!isConstFunction) {
                                        node.intrinsicValue = IntrinsicModel.FALSE;
                                        return false;
                                    }
                                    value = testValue;
                                }

                                // we can refer to the accumulated key values, compute overlap of values
                                // if values do overlap, keep only our value otherwise invalidate entire model
                                if (tempKeyValues.contains(value)) {
                                    // x in ('a,'b') and x = 'a' then x = 'b' can't happen
                                    if (tempKeyValues.size() > 1) {
                                        clearKeys();
                                        addValue(node, b, value);
                                    }
                                } else if (tempKeyValues.size() > 0) {
                                    // "x in ('a','b') and x = 'c' means we have a conflicting predicates
                                    clearKeys();
                                    node.intrinsicValue = IntrinsicModel.TRUE;
                                    model.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }

                                // x not in ('a', 'b') and x = 'a'  or
                                // x not in ($1, 'a') and x = $1  means we have conflicting predicates
                                if (tempKeyExcludedValues.contains(value)) {
                                    if (value != null) {
                                        int idx = tempKeyExcludedValues.getListIndexOf(value);
                                        if (!isTypeMismatch(tempKeyExcludedValueType.get(idx), b.type)) {
                                            // clear all excluded values because conflict was detected
                                            clearExcludedKeys();
                                            node.intrinsicValue = IntrinsicModel.TRUE;
                                            model.intrinsicValue = IntrinsicModel.FALSE;
                                            return false;
                                        }
                                    }
                                }

                                // no conflicts detected, so just add the value
                                addValue(node, b, value);
                                return true;
                            } else if (model.keyColumn == null || isMoreSelective(model, m, reader, index)) {
                                if (!isCorrectType(b.type) || isBindVariableOfNonKeyType(b, executionContext)) {
                                    b.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }
                                if (b.type == ExpressionNode.FUNCTION) {
                                    CharSequence testValue = getStrFromFunction(functionParser, b, m, executionContext);
                                    if (!isConstFunction) {
                                        node.intrinsicValue = IntrinsicModel.FALSE;
                                        return false;
                                    }
                                    value = testValue;
                                }

                                model.keyColumn = columnName;
                                clearKeys();
                                clearExcludedKeys();
                                resetNodes();
                                addValue(node, b, value);
                                return true;
                            }
                            keyNodes.add(node);
                            return true;
                        }
                        // fall through
                    default:
                        return false;
                }
            }
        }
        // special case for ts = (<subquery>) and similar cases
        if (!isScanFilterCopy && a.type == ExpressionNode.LITERAL && isTimestamp(a) && b.type == ExpressionNode.QUERY) {
            if (isTimestampOnly) {
                if (scalarBoundDepth >= MAX_SPECULATIVE_SCALAR_BOUND_DEPTH) {
                    return false;
                }
                scalarBoundSpeculated = true;
            }
            Function func = parseScalarSubQueryBound(b, functionParser, m, executionContext);
            try {
                if (checkCursorFunctionReturnsSingleTimestamp(func)) {
                    if (isTimestampOnly) {
                        final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(func, b.position);
                        func = null;
                        shareScalarSubQueryBound(ssf, b);
                        model.intersectRuntimeTimestamp(ssf, b.position);
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    }
                    final Function ownedFunc = func;
                    func = null;
                    return analyzeTimestampEqualsFunction(timestampDriver, model, node, ownedFunc, b.position, false);
                }
                final Function ownedFunc = func;
                func = null;
                if (isTimestampOnly) {
                    parkDeclinedScalarBound(ownedFunc, b);
                } else {
                    Misc.free(ownedFunc);
                }
            } catch (Throwable th) {
                Misc.free(func, th);
                throw th;
            }
        }
        return false;
    }

    private boolean analyzeGreater(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            boolean equalsTo,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        checkNodeValid(node);

        if (nodesEqual(node.lhs, node.rhs)) {
            if (isTimestampOnly) {
                if (!equalsTo && node.lhs.type == ExpressionNode.LITERAL && isTimestamp(node.lhs)) {
                    model.intersectEmpty();
                    return true;
                }
                return false;
            }
            // x > x is a contradiction; x >= x is a tautology. The contradiction
            // sets FALSE unconditionally (a sibling conjunct that already set
            // FALSE stays FALSE either way). The tautology only writes TRUE if
            // the model has not already been killed by an earlier conjunct;
            // otherwise the write would clobber that FALSE and let the planner
            // into the index-driven path with empty key value lists.
            if (!equalsTo) {
                model.intrinsicValue = IntrinsicModel.FALSE;
            } else if (model.intrinsicValue != IntrinsicModel.FALSE) {
                model.intrinsicValue = IntrinsicModel.TRUE;
            }
            return false;
        }

        if (timestamp == null) {
            return false;
        }

        if (node.lhs.type == ExpressionNode.LITERAL && Chars.equalsIgnoreCase(node.lhs.token, timestamp)) {
            return analyzeTimestampGreater(timestampDriver, model, node, equalsTo, functionParser, metadata, executionContext, node.rhs);
        } else if (node.rhs.type == ExpressionNode.LITERAL && Chars.equalsIgnoreCase(node.rhs.token, timestamp)) {
            return analyzeTimestampLess(timestampDriver, model, node, equalsTo, functionParser, metadata, executionContext, node.lhs);
        }

        return analyzeMonotonicTimestamp(timestampDriver, model, node, node.lhs, node.rhs, null, equalsTo, false, functionParser, metadata, executionContext)
                || analyzeMonotonicTimestamp(timestampDriver, model, node, node.rhs, null, node.lhs, equalsTo, false, functionParser, metadata, executionContext);
    }

    private boolean analyzeIn(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata metadata,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        if (node.paramCount < 2) {
            throw SqlException.$(node.position, "Too few arguments for 'in'");
        }

        final ExpressionNode col = node.paramCount < 3 ? node.lhs : node.args.getLast();
        if (col.type != ExpressionNode.LITERAL) {
            if (referencesTimestamp(col)) {
                if (node.paramCount == 2 && node.rhs.type == ExpressionNode.CONSTANT) {
                    // a quoted constant is an interval ('2022-01' spans a month), a bare one a point
                    final ExpressionNode inArg = node.rhs;
                    return Chars.isQuoted(inArg.token)
                            ? analyzeMonotonicTimestampInInterval(model, node, col, inArg, functionParser, metadata, executionContext)
                            : analyzeMonotonicTimestamp(timestampDriver, model, node, col, inArg, inArg, true, false, functionParser, metadata, executionContext);
                }
                if (node.paramCount > 2) {
                    return analyzeMonotonicTimestampInList(timestampDriver, model, node, col, functionParser, metadata, executionContext);
                }
                // a no-op wrapper reduces `g(ts) IN X` to `ts IN X`
                if (isIdentityTimestampOperand(col, functionParser, metadata, executionContext)) {
                    return analyzeInInterval(timestampDriver, model, col, node, false, functionParser, metadata, executionContext, true);
                }
            }
            return false;
        }

        if (isTimestampOnly && !isTimestamp(col)) {
            return false;
        }

        final CharSequence column = translator.translateAlias(col.token);
        if (metadata.getColumnIndexQuiet(column) == -1) {
            throw SqlException.invalidColumn(col.position, col.token);
        }
        return analyzeInInterval(timestampDriver, model, col, node, false, functionParser, metadata, executionContext, false)
                || (!isTimestampOnly && analyzeListOfValues(model, column, metadata, node, isKeyColumnSuppressed, reader, functionParser, executionContext))
                || (!isTimestampOnly && analyzeInLambda(model, column, metadata, node, isKeyColumnSuppressed, reader));
    }

    private boolean analyzeInInterval(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode col,
            ExpressionNode in,
            boolean isNegated,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            boolean isDesignatedTimestampColumn
    ) throws SqlException {
        if (!isDesignatedTimestampColumn && !isTimestamp(col)) {
            return false;
        }
        int oldIntervalFuncType = executionContext.getIntervalFunctionType();
        try {
            executionContext.setIntervalFunctionType(IntervalUtils.getIntervalType(timestampDriver.getTimestampType()));
            if (in.paramCount == 2) {
                ExpressionNode inArg = in.rhs;
                if (inArg.type == ExpressionNode.CONSTANT) {
                    // Single value ts in '2010-01-01' - treat string literal as an interval, not single Timestamp point
                    if (isNullKeyword(inArg.token)) {
                        if (isTimestampOnly) {
                            if (!isNegated) {
                                model.intersectEmpty();
                                in.intrinsicValue = IntrinsicModel.TRUE;
                                return true;
                            }
                            return false;
                        }
                        if (!isNegated) {
                            model.intersectIntervals(Numbers.LONG_NULL, Numbers.LONG_NULL);
                        } else {
                            model.subtractIntervals(Numbers.LONG_NULL, Numbers.LONG_NULL);
                        }
                    } else {
                        if (isTimestampOnly && isUnquotedNonLongConstant(inArg)) {
                            return false;
                        }
                        if (Chars.isQuoted(inArg.token)) {
                            if (!isNegated) {
                                model.intersectIntervals(inArg.token, 1, inArg.token.length() - 1, inArg.position);
                            } else {
                                model.subtractIntervals(inArg.token, 1, inArg.token.length() - 1, inArg.position);
                            }
                        } else {
                            try {
                                final long ts = Numbers.parseLong(inArg.token);
                                if (!isNegated) {
                                    model.intersectIntervals(ts, ts);
                                } else {
                                    model.subtractIntervals(ts, ts);
                                }
                            } catch (NumericException e) {
                                throw SqlException.$(inArg.position, "Invalid date: ").put(inArg.token);
                            }
                        }
                    }
                    in.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                } else if (isFunc(inArg)) {
                    // Single value ts in $1 - treat string literal as an interval, not single Timestamp point
                    Function func = parseTimestampBoundFunction(functionParser, inArg, metadata, executionContext);
                    if (func == null) {
                        return false;
                    }
                    try {
                        if (checkFunctionCanBeStrInterval(executionContext, func)) {
                            if (func.isConstant()) {
                                CharSequence funcVal = func.getStrA(null);
                                if (!isNegated) {
                                    model.intersectIntervals(funcVal, 0, funcVal.length(), inArg.position);
                                } else {
                                    model.subtractIntervals(funcVal, 0, funcVal.length(), inArg.position);
                                }
                                final Function ownedFunc = func;
                                func = null;
                                Misc.free(ownedFunc);
                            } else if (func.isRuntimeConstant()
                                    && (!isScanFilterCopy || functionParser.isLastFunctionNonThrowing())) {
                                final Function ownedFunc = func;
                                func = null;
                                if (!isNegated) {
                                    model.intersectRuntimeIntervals(ownedFunc, inArg.position);
                                } else {
                                    model.subtractRuntimeIntervals(ownedFunc, inArg.position);
                                }
                            } else {
                                final Function ownedFunc = func;
                                func = null;
                                Misc.free(ownedFunc);
                                return false;
                            }
                            in.intrinsicValue = IntrinsicModel.TRUE;
                            return true;
                        } else if (checkFunctionCanBeInterval(func)) {
                            if (func.isConstant()) {
                                Interval interval = timestampDriver.fixInterval(func.getInterval(null), func.getType());
                                if (!isNegated) {
                                    model.intersectIntervals(interval.getLo(), interval.getHi());
                                } else {
                                    model.subtractIntervals(interval.getLo(), interval.getHi());
                                }
                                in.intrinsicValue = IntrinsicModel.TRUE;
                                final Function ownedFunc = func;
                                func = null;
                                Misc.free(ownedFunc);
                                return true;
                            } else if (func.isRuntimeConstant()
                                    && (!isScanFilterCopy || functionParser.isLastFunctionNonThrowing())) {
                                final Function ownedFunc = func;
                                func = null;
                                if (!isNegated) {
                                    model.intersectRuntimeIntervals(ownedFunc, inArg.position);
                                } else {
                                    model.subtractRuntimeIntervals(ownedFunc, inArg.position);
                                }
                                in.intrinsicValue = IntrinsicModel.TRUE;
                                return true;
                            }
                            final Function ownedFunc = func;
                            func = null;
                            Misc.free(ownedFunc);
                            return false;
                        } else {
                            if (!checkTimestampBoundFunction(metadata, executionContext, func, inArg.position)) {
                                final Function ownedFunc = func;
                                func = null;
                                Misc.free(ownedFunc);
                                return false;
                            }
                            // This is IN (TIMESTAMP) / NOT IN (TIMESTAMP) one value which is timestamp and not a STRING
                            // This is same as equals / not equals
                            final Function ownedFunc = func;
                            func = null;
                            return isNegated
                                    ? analyzeTimestampNotEqualsFunction(
                                    timestampDriver,
                                    model,
                                    in,
                                    ownedFunc,
                                    inArg.position,
                                    functionParser.isLastFunctionNonThrowing()
                            )
                                    : analyzeTimestampEqualsFunction(
                                    timestampDriver,
                                    model,
                                    in,
                                    ownedFunc,
                                    inArg.position,
                                    functionParser.isLastFunctionNonThrowing()
                            );
                        }
                    } catch (Throwable th) {
                        Misc.free(func, th);
                        throw th;
                    }
                }
            } else {
                // Multiple values: treat as multiple Timestamp points.
                final int n = in.args.size() - 1;
                if (isNegated) {
                    tempInIntervals.clear();
                    tmpFunctions.clear();
                    try {
                        for (int i = 0; i < n; i++) {
                            ExpressionNode inListItem = in.args.getQuick(i);
                            if (inListItem.type != ExpressionNode.CONSTANT) {
                                if (inListItem.type != ExpressionNode.FUNCTION || containsSubQuery(inListItem)) {
                                    return false;
                                }
                                final Function func = functionParser.parseFunction(inListItem, metadata, executionContext);
                                tmpFunctions.add(func);
                                if (!func.isConstant() || !(checkFunctionCanBeStrInterval(executionContext, func) || checkFunctionCanBeTimestamp(metadata, executionContext, func))) {
                                    return false;
                                }
                            } else if (isTimestampOnly && (isNullKeyword(inListItem.token) || isUnquotedNonLongConstant(inListItem))) {
                                return false;
                            }
                        }

                        int nonConstCountFuncIndex = 0;
                        if (isTimestampOnly) {
                            for (int i = 0; i < n; i++) {
                                ExpressionNode inListItem = in.args.getQuick(i);
                                if (inListItem.type != ExpressionNode.CONSTANT) {
                                    final Function func = tmpFunctions.getQuick(nonConstCountFuncIndex++);
                                    if (getTimestampFromConstFunction(timestampDriver, func, inListItem.position, false) == Numbers.LONG_NULL) {
                                        return false;
                                    }
                                }
                            }
                            nonConstCountFuncIndex = 0;
                        }

                        for (int i = 0; i < n; i++) {
                            ExpressionNode inListItem = in.args.getQuick(i);
                            long ts;
                            if (inListItem.type == ExpressionNode.CONSTANT) {
                                ts = parseTokenAsTimestamp(timestampDriver, inListItem);
                            } else {
                                final Function func = tmpFunctions.getQuick(nonConstCountFuncIndex++);
                                ts = getTimestampFromConstFunction(timestampDriver, func, inListItem.position, false);
                            }
                            tempInIntervals.add(ts, ts);
                        }
                        IntervalUtils.sortAndUnionInPlace(tempInIntervals, 0);
                        IntervalUtils.invert(tempInIntervals, 0);
                        model.intersectStaticIntervals(tempInIntervals);
                    } finally {
                        if (tmpFunctions.size() > MAX_RETAINED_SCRATCH_CAPACITY) {
                            hasOversizedScratch = true;
                        }
                        Misc.freeObjListAndClear(tmpFunctions);
                        clearBoundedLongList(tempInIntervals);
                    }
                    in.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }

                // Positive multi-value ts IN (v1, v2, ...): accumulate all items into a local
                // union (supporting constants, constant functions, and runtime constants) and
                // intersect atomically into model so outer filters combine cleanly.
                tempInIntervals.clear();
                tmpFunctions.clear();
                tempPos.clear();
                try {
                    for (int i = 0; i < n; i++) {
                        final ExpressionNode inListItem = in.args.getQuick(i);
                        if (inListItem.type == ExpressionNode.CONSTANT) {
                            if (isNullKeyword(inListItem.token)) {
                                if (!isTimestampOnly) {
                                    tempInIntervals.add(Numbers.LONG_NULL, Numbers.LONG_NULL);
                                }
                            } else {
                                if (isTimestampOnly && isUnquotedNonLongConstant(inListItem)) {
                                    return false;
                                }
                                final long ts = parseTokenAsTimestamp(timestampDriver, inListItem);
                                tempInIntervals.add(ts, ts);
                            }
                        } else if (isFunc(inListItem)) {
                            final Function func = parseTimestampBoundFunction(functionParser, inListItem, metadata, executionContext);
                            if (func == null) {
                                return false;
                            }
                            boolean kept = false;
                            try {
                                if (func.isConstant()
                                        && (checkFunctionCanBeStrInterval(executionContext, func)
                                        || checkFunctionCanBeTimestamp(metadata, executionContext, func))) {
                                    final long ts = getTimestampFromConstFunction(timestampDriver, func, inListItem.position, false);
                                    if (ts != Numbers.LONG_NULL || !isTimestampOnly) {
                                        tempInIntervals.add(ts, ts);
                                    }
                                } else if (func.isRuntimeConstant()
                                        && ColumnType.isTimestamp(func.getType())
                                        && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, functionParser.isLastFunctionNonThrowing()))) {
                                    tmpFunctions.add(func);
                                    tempPos.add(inListItem.position);
                                    kept = true;
                                } else {
                                    return false;
                                }
                            } finally {
                                if (!kept) {
                                    Misc.free(func);
                                }
                            }
                        } else {
                            return false;
                        }
                    }

                    IntervalUtils.sortAndUnionInPlace(tempInIntervals, 0);
                    if (tmpFunctions.size() == 0) {
                        if (tempInIntervals.size() == 0) {
                            model.intersectEmpty();
                        } else {
                            model.intersectStaticIntervals(tempInIntervals);
                        }
                    } else {
                        final IntrinsicModel inModel = models.next();
                        inModel.of(
                                timestampDriver.getTimestampType(),
                                PartitionBy.NONE,
                                executionContext.getCairoEngine().getConfiguration()
                        );
                        try {
                            if (tempInIntervals.size() > 0) {
                                inModel.intersectStaticIntervals(tempInIntervals);
                            }
                            for (int i = 0, m = tmpFunctions.size(); i < m; i++) {
                                final Function fn = tmpFunctions.getQuick(i);
                                final int pos = tempPos.getQuick(i);
                                tmpFunctions.setQuick(i, null);
                                inModel.unionRuntimeTimestamp(fn, pos);
                            }
                            model.intersectModel(inModel);
                            if (model.isEmptyIntervalSet()) {
                                model.intrinsicValue = IntrinsicModel.FALSE;
                            }
                        } catch (Throwable th) {
                            inModel.clearIntervalFilters(th);
                            throw th;
                        } finally {
                            try {
                                inModel.clear();
                            } finally {
                                models.release(inModel);
                            }
                        }
                    }
                    in.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                } finally {
                    if (tmpFunctions.size() > MAX_RETAINED_SCRATCH_CAPACITY) {
                        hasOversizedScratch = true;
                    }
                    Misc.freeObjListAndClear(tmpFunctions);
                    clearBoundedIntList(tempPos);
                    clearBoundedLongList(tempInIntervals);
                }
            }
        } finally {
            executionContext.setIntervalFunctionType(oldIntervalFuncType);
        }

        return false;
    }

    private boolean analyzeInLambda(
            IntrinsicModel model,
            CharSequence columnName,
            RecordMetadata m,
            ExpressionNode node,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        int columnIndex = m.getColumnIndex(columnName);
        if (isColumnPreferredOrIndexedAndKeyColumnAllowed(columnName, m, isKeyColumnSuppressed)) {
            if (preferredKeyColumn != null && !Chars.equalsIgnoreCase(columnName, preferredKeyColumn)) {
                return false;
            }

            if (node.rhs == null || node.rhs.type != ExpressionNode.QUERY) {
                return false;
            }

            // check if we already have indexed column, and it is of worse selectivity
            if (model.keyColumn != null
                    && (!Chars.equalsIgnoreCase(model.keyColumn, columnName))
                    && !isMoreSelective(model, m, reader, columnIndex)) {
                return false;
            }

            if ((Chars.equalsIgnoreCaseNc(columnName, model.keyColumn) && model.keySubQuery != null) || node.paramCount > 2) {
                throw SqlException.$(node.position, "Multiple lambda expressions not supported");
            }

            clearKeys();
            tempKeyValuePos.add(node.position);
            tempKeyValueType.add(node.type);
            model.keySubQuery = node.rhs.queryModel;

            // revert previously processed nodes
            revertNodes(keyNodes);
            model.keyColumn = columnName;
            keyNodes.add(node);
            node.intrinsicValue = IntrinsicModel.TRUE;
            return true;
        }
        return false;
    }

    private boolean analyzeLess(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            boolean equalsTo,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {

        checkNodeValid(node);

        if (nodesEqual(node.lhs, node.rhs)) {
            if (isTimestampOnly) {
                if (!equalsTo && node.lhs.type == ExpressionNode.LITERAL && isTimestamp(node.lhs)) {
                    model.intersectEmpty();
                    return true;
                }
                return false;
            }
            // See analyzeGreater for the rationale: contradiction sets FALSE,
            // tautology only sets TRUE when the model is not already FALSE.
            if (!equalsTo) {
                model.intrinsicValue = IntrinsicModel.FALSE;
            } else if (model.intrinsicValue != IntrinsicModel.FALSE) {
                model.intrinsicValue = IntrinsicModel.TRUE;
            }
            return false;
        }

        if (timestamp == null) {
            return false;
        }

        if (node.lhs.type == ExpressionNode.LITERAL && Chars.equalsIgnoreCase(node.lhs.token, timestamp)) {
            return analyzeTimestampLess(timestampDriver, model, node, equalsTo, functionParser, metadata, executionContext, node.rhs);
        } else if (node.rhs.type == ExpressionNode.LITERAL && Chars.equalsIgnoreCase(node.rhs.token, timestamp)) {
            return analyzeTimestampGreater(timestampDriver, model, node, equalsTo, functionParser, metadata, executionContext, node.lhs);
        }

        return analyzeMonotonicTimestamp(timestampDriver, model, node, node.lhs, null, node.rhs, equalsTo, false, functionParser, metadata, executionContext)
                || analyzeMonotonicTimestamp(timestampDriver, model, node, node.rhs, node.lhs, null, equalsTo, false, functionParser, metadata, executionContext);
    }

    // checks and merges given in list with temp keys
    // NOTE: sets containing bind variables can't be merged
    private boolean analyzeListOfValues(
            IntrinsicModel model,
            CharSequence columnName,
            RecordMetadata meta,
            ExpressionNode node,
            boolean isKeyColumnSuppressed,
            TableReader reader,
            FunctionParser functionParser,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int columnIndex = meta.getColumnIndex(columnName);
        boolean newColumn = true;

        // Note: "preferred" is an unfortunate name, the actual meaning is a "column from a 'LATEST ON' clause".
        // Moreover, it is only populated when "latest on" has a single SYMBOL column.
        // Q: Why does isKeyColumnSuppressed gate index usage here?
        // A: isKeyColumnSuppressed is set whenever no latest-by factory can consume a key intrinsic - a multi-column
        //    or a non-symbol single-column LATEST ON. A multi-column LATEST BY cannot use index-based scans
        //    because one indexed column alone does not identify the "latest" record (that needs all the
        //    LATEST BY columns); a non-symbol key has no symbol index to scan at all. In both cases the
        //    predicate must stay a residual filter, so disable key extraction. See
        //    isColumnPreferredOrIndexedAndKeyColumnAllowed for the full rule.
        if (isColumnPreferredOrIndexedAndKeyColumnAllowed(columnName, meta, isKeyColumnSuppressed)) {
            // check if we already have indexed column, and it is of worse selectivity
            if (model.keyColumn != null
                    && (newColumn = !Chars.equalsIgnoreCase(model.keyColumn, columnName))
                    && !isMoreSelective(model, meta, reader, columnIndex)) {
                return false;
            }

            // if key values contain bind variable then we can't merge it with any other set and have to push this list to filter,
            // we can only create a new list of keys (=newColumn)
            if (!allKeyValuesAreKnown && !newColumn) {
                return false;
            }

            int i = node.paramCount - 1;
            tempKeys.clear();
            tempPos.clear();
            tempType.clear();
            boolean tmpAllKeyValuesAreKnown = true;

            if (i == 1) {
                if (node.rhs == null ||
                        (node.rhs.type != ExpressionNode.CONSTANT && node.rhs.type != ExpressionNode.BIND_VARIABLE && node.rhs.type != ExpressionNode.FUNCTION) ||
                        (!newColumn && node.rhs.type == ExpressionNode.BIND_VARIABLE && tempKeyValues.size() > 0) ||
                        isBindVariableOfNonKeyType(node.rhs, executionContext)) {
                    return false;
                }

                CharSequence value;

                if (node.rhs.type == ExpressionNode.FUNCTION) {
                    CharSequence testValue = getStrFromFunction(functionParser, node.rhs, meta, executionContext);
                    if (!isConstFunction) {
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return false;
                    }
                    value = testValue;
                } else if (isNullKeyword(node.rhs.token)) {
                    value = null;
                } else {
                    value = unquote(node.rhs.token);
                }

                if (tempKeys.add(value)) {
                    tempPos.add(node.position);
                    tempType.add(node.rhs.type);
                    tmpAllKeyValuesAreKnown = (node.rhs.type != ExpressionNode.BIND_VARIABLE);
                }
            } else {
                for (i--; i > -1; i--) {
                    ExpressionNode c = node.args.getQuick(i);
                    // Reject if the value is not a constant/bind variable/function, or is a bind variable of a non-key type.
                    // Also reject bind variables when merging with existing keys (!newColumn && tempKeyValues.size() > 0),
                    // since we can't merge bind variables with already collected key values.
                    if ((c.type != ExpressionNode.CONSTANT && c.type != ExpressionNode.BIND_VARIABLE && c.type != ExpressionNode.FUNCTION) ||
                            (!newColumn && c.type == ExpressionNode.BIND_VARIABLE && tempKeyValues.size() > 0) ||
                            isBindVariableOfNonKeyType(c, executionContext)) {
                        return false;
                    }

                    if (isNullKeyword(c.token)) {
                        if (tempKeys.add((CharSequence) null)) {
                            tempPos.add(c.position);
                            tempType.add(c.type);
                        }
                    } else {
                        CharSequence value;
                        if (c.type == ExpressionNode.FUNCTION) {
                            CharSequence testValue = getStrFromFunction(functionParser, c, meta, executionContext);
                            if (!isConstFunction) {
                                node.intrinsicValue = IntrinsicModel.FALSE;
                                return false;
                            }
                            value = testValue;
                        } else {
                            value = unquote(c.token);
                        }

                        if (!addTempKey(value, c.position, c.type)) {
                            return false;
                        }
                        tmpAllKeyValuesAreKnown &= (c.type != ExpressionNode.BIND_VARIABLE);
                    }
                }
            }

            // clear values if this is new column and reset intrinsic values on nodes associated with old column
            if (newColumn) {
                clearAllKeys();
                tempKeyValues.addAll(tempKeys);
                tempKeyValuePos.addAll(tempPos);
                tempKeyValueType.addAll(tempType);
                allKeyValuesAreKnown = tmpAllKeyValuesAreKnown;
                model.keyColumn = columnName;
                keyNodes.add(node);
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }

            if (tempKeyValues.size() == 0) {
                tempKeyValues.addAll(tempKeys);
                tempKeyValuePos.addAll(tempPos);
                tempKeyValueType.addAll(tempType);
            } else if (!tmpAllKeyValuesAreKnown) {
                node.intrinsicValue = IntrinsicModel.FALSE;
                return false;
            }

            allKeyValuesAreKnown &= tmpAllKeyValuesAreKnown;

            if (model.keySubQuery == null) {
                // calculate overlap of values
                mergeKeys(model, true);
                //we can't merge sets with bind vars so push excluded keys to filter
                if (tempKeyExcludedValues.size() > 0 && (!allKeyValuesAreKnown || !allKeyExcludedValuesAreKnown)) {
                    clearExcludedKeys();
                    resetExcludedNodes();
                }

                keyNodes.add(node);
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
        }
        return false;
    }

    /**
     * Recognizes {@code g(ts)} constrained to {@code [loBoundNode, hiBoundNode]}, where {@code g}
     * is a chain of {@link MonotonicTimestampFunction}s over the designated timestamp, and pushes
     * the inverted value range onto the timestamp axis as an interval. Either bound node may be
     * null (open-ended comparison); the same node may bound both ends ('=' / single-value 'in').
     * <p>
     * Compiles the operand and inverts the chain once for both ends. A constant end folds at
     * compile time; a runtime end is deferred to {@link TimestampMonotonicInverter}. Returns true
     * only when the inversion is exact and the predicate is therefore fully captured by the
     * interval; an inexact (SUPERSET) inversion still widens the interval but keeps the residual
     * row filter. Recognition is additive: any compile or parse failure falls back to a row filter.
     */
    private boolean analyzeMonotonicTimestamp(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            ExpressionNode operandNode,
            ExpressionNode loBoundNode,
            ExpressionNode hiBoundNode,
            boolean equalsTo,
            boolean isBetween,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) {
        Function head = compileMonotonicChain(operandNode, functionParser, metadata, executionContext);
        if (head == null) {
            return false;
        }
        // The inverter (for a runtime bound) RETAINS its monotonic chain, so it cannot reference the
        // shared tempMonotonicChain, which the next predicate's compileMonotonicChain clears (and a
        // subquery bound re-enters compileMonotonicChain mid-call, clobbering it). Instead of copying
        // tempMonotonicChain, both the inverter's evaluate() and the compile-time probe below traverse
        // the owned head's linked chain (head -> getTimestampArg() -> ...), which is stable and holds
        // the same functions in the same outermost-first order. The constant path below runs before any
        // runtime bound is resolved and no subquery can reach it, so it still reads tempMonotonicChain.
        Function loBound = null;
        Function hiBound = null;
        try {
            // Bounds are compared in the outermost function's output domain: a timestamp
            // (any precision) or an integer (year() -> int, ts::long -> long).
            final int outType = head.getType();
            final TimestampDriver outDriver = ColumnType.isTimestamp(outType) ? ColumnType.getTimestampDriver(outType) : timestampDriver;

            // An unset end defaults to the open sentinel, which foldInvert treats as unbounded.
            long loConst = Long.MIN_VALUE;
            long hiConst = Long.MAX_VALUE;
            if (loBoundNode != null) {
                switch (resolveScalarBound(outType, outDriver, loBoundNode, equalsTo, true, functionParser, metadata, executionContext)) {
                    case BOUND_CONST:
                        loConst = resolvedBoundConst;
                        break;
                    case BOUND_FUNC:
                        loBound = resolvedBoundFunc;
                        break;
                    case BOUND_EMPTY:
                        model.intersectEmpty();
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    case BOUND_FALSE:
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return false;
                    default:
                        return false;
                }
            }
            if (hiBoundNode != null) {
                switch (resolveScalarBound(outType, outDriver, hiBoundNode, equalsTo, false, functionParser, metadata, executionContext)) {
                    case BOUND_CONST:
                        hiConst = resolvedBoundConst;
                        break;
                    case BOUND_FUNC:
                        hiBound = resolvedBoundFunc;
                        break;
                    case BOUND_EMPTY:
                        model.intersectEmpty();
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    case BOUND_FALSE:
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return false;
                    default:
                        return false;
                }
            }

            final boolean hasRuntime = loBound != null || hiBound != null;
            if (!hasRuntime) {
                // BETWEEN tolerates reversed bounds; both ends are points, so normalizing is exact
                if (isBetween && loConst > hiConst) {
                    final long t = loConst;
                    loConst = hiConst;
                    hiConst = t;
                }
                intervalScratch.of(loConst, hiConst);
                final int soundness = foldInvert(tempMonotonicChain, intervalScratch);
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return false;
                }
                if (intervalScratch.getLo() > intervalScratch.getHi()) {
                    model.intersectEmpty();
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                model.intersectIntervals(intervalScratch.getLo(), intervalScratch.getHi());
                if (soundness == MonotonicTimestampFunction.EXACT) {
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                return false;
            }

            // A scalar SUBQUERY bound (e.g. >= (SELECT ...)) is compiled twice: once for this
            // pruning inverter and once for the retained residual filter. If the sub-query's two
            // cursor opens are not PROVABLY going to yield the same value within this execution,
            // pruning could drop rows the residual filter would keep, so skip pruning and let the
            // residual filter be the single source of truth.
            // Function.isStableWithinExecution() is the purpose-built property and is fail-safe:
            // unknown sub-query shapes report unstable and never prune. Provably deterministic
            // sub-query bounds (e.g. max(ts) over a plain scan) prune, and so do execution-scoped
            // runtime constants - (SELECT now()), (SELECT $1::timestamp) - because both opens
            // re-read the same frozen SqlExecutionContext snapshot. Traversal-unstable sources
            // such as (SELECT rnd_timestamp(...)) remain residual-only. The finally below frees
            // loBound/hiBound/head (ownership has not yet transferred to the inverter).
            if ((loBound instanceof ScalarSubQueryTimestampFunction && !loBound.isStableWithinExecution())
                    || (hiBound instanceof ScalarSubQueryTimestampFunction && !hiBound.isStableWithinExecution())) {
                return false;
            }

            // A constant end of a mixed BETWEEN is carried into the inverter (as a point) rather than
            // applied statically, so both ends are resolved and normalized together at scan open.
            final int soundness = foldInvertProbe(head);
            if (soundness == MonotonicTimestampFunction.NONE || model.isEmptyIntervalSet()) {
                return false;
            }
            final TimestampMonotonicInverter inverter = new TimestampMonotonicInverter(
                    head,
                    loBound,
                    loBound != null ? adjustComparison(equalsTo, true) : 0,
                    loConst,
                    hiBound,
                    hiBound != null ? adjustComparison(equalsTo, false) : 0,
                    hiConst,
                    isBetween,
                    outDriver
            );
            // Share one evaluation of each scalar sub-query bound between this pruning inverter and
            // the retained residual filter: the bound publishes its single per-execution value into a
            // holder that the residual (re-compiled from the same sub-query node) reads instead of
            // opening the sub-query again. Without this, a commit between the two opens could make
            // pruning stricter than the residual and silently drop qualifying rows.
            shareScalarSubQueryBound(loBound, loBoundNode);
            shareScalarSubQueryBound(hiBound, hiBoundNode);
            head = loBound = hiBound = null; // ownership transferred to the inverter
            model.intersectMonotonicTimestamp(inverter);
            // a runtime bound may not be invertible when the scan opens, so it only prunes
            // and the predicate stays a residual filter. Unstable scalar SUBQUERY bounds (e.g.
            // rnd_*) are handled above (pruning skipped, residual only); execution-stable bounds
            // (bind variables, now(), deterministic sub-queries) prune safely, and non-deterministic
            // direct FUNCTION bounds (systimestamp/sysdate) are rejected by resolveScalarBound
            // before reaching here.
            return false;
        } catch (SqlException | CairoException e) {
            return false;
        } finally {
            // Only reached with a non-null bound when pruning was declined (the adopted path nulls
            // them out above). A declined scalar sub-query bound is about to be generated again by
            // the retained residual filter, so hand the compile over instead of discarding it.
            parkDeclinedScalarBound(loBound, loBoundNode);
            if (hiBound != loBound) {
                parkDeclinedScalarBound(hiBound, hiBoundNode);
            }
            Misc.free(head);
        }
    }

    /**
     * Recognizes {@code g(ts) IN '<interval>'} where the constant denotes a timestamp interval
     * (a partial date such as '2022-01' spans a whole month), matching the runtime
     * {@code in()} semantics rather than a single point. The interval is inverted onto the
     * timestamp axis for partition pruning while the predicate is kept as a residual row filter
     * unless the inversion is exact, so a wider-than-exact inversion can never drop matching rows.
     */
    private boolean analyzeMonotonicTimestampInInterval(
            IntrinsicModel model,
            ExpressionNode node,
            ExpressionNode operandNode,
            ExpressionNode inArg,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) {
        final Function head = compileMonotonicChain(operandNode, functionParser, metadata, executionContext);
        if (head == null) {
            return false;
        }
        try {
            final int outType = head.getType();
            // the interval form applies only to timestamp-domain chains
            if (!ColumnType.isTimestamp(outType)) {
                return false;
            }
            // Decline date-variable tick strings ($today, $now, etc.) on wrapped monotonic
            // functions to avoid freezing dynamic dates at compile time (#8640).
            if (DateExpressionEvaluator.containsDateVariable(inArg.token, 1, inArg.token.length() - 1)) {
                return false;
            }
            final TimestampDriver outDriver = ColumnType.getTimestampDriver(outType);
            tempInIntervals.clear();
            tempInvertedIntervals.clear();
            try {
                IntervalUtils.parseTickExpr(
                        outDriver,
                        executionContext.getCairoEngine().getConfiguration(),
                        inArg.token,
                        1,
                        inArg.token.length() - 1,
                        inArg.position,
                        tempInIntervals,
                        intervalSink
                );
            } catch (SqlException | CairoException e) {
                return false;
            }
            if (tempInIntervals.size() == 0) {
                model.intersectEmpty();
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            boolean allExact = true;
            for (int i = 0, n = tempInIntervals.size(); i < n; i += 2) {
                intervalScratch.of(tempInIntervals.getQuick(i), tempInIntervals.getQuick(i + 1));
                final int soundness = foldInvert(tempMonotonicChain, intervalScratch);
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return false;
                }
                if (soundness == MonotonicTimestampFunction.SUPERSET) {
                    allExact = false;
                }
                if (intervalScratch.getLo() <= intervalScratch.getHi()) {
                    tempInvertedIntervals.add(intervalScratch.getLo(), intervalScratch.getHi());
                }
            }
            if (tempInvertedIntervals.size() == 0) {
                model.intersectEmpty();
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            IntervalUtils.sortAndUnionInPlace(tempInvertedIntervals, 0);
            model.intersectStaticIntervals(tempInvertedIntervals);
            if (allExact) {
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            return false;
        } catch (CairoException e) {
            return false;
        } finally {
            tempInIntervals.clear();
            tempInvertedIntervals.clear();
            Misc.free(head);
        }
    }

    /**
     * Recognizes {@code g(ts) IN (c1, c2, ...)} where {@code g} is a chain of
     * {@link MonotonicTimestampFunction}s and every list element is a compile-time constant in
     * {@code g}'s output domain. Each point is inverted through {@code g}, unioned, and
     * intersected into {@code model}.
     */
    private boolean analyzeMonotonicTimestampInList(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            ExpressionNode operandNode,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final Function head = compileMonotonicChain(operandNode, functionParser, metadata, executionContext);
        if (head == null) {
            return false;
        }
        if (tempMonotonicChain.size() == 0) {
            Misc.free(head);
            return analyzeInInterval(timestampDriver, model, operandNode, node, false, functionParser, metadata, executionContext, true);
        }
        try {
            final int outType = head.getType();
            final boolean isTsOut = ColumnType.isTimestamp(outType);
            final TimestampDriver outDriver = isTsOut ? ColumnType.getTimestampDriver(outType) : timestampDriver;
            final int n = node.args.size() - 1;
            tempInvertedIntervals.clear();
            boolean allExact = true;
            for (int i = 0; i < n; i++) {
                final ExpressionNode item = node.args.getQuick(i);
                final long v;
                if (item.type == ExpressionNode.CONSTANT) {
                    if (isNullKeyword(item.token)) {
                        continue;
                    }
                    if (isTsOut) {
                        try {
                            v = Chars.isQuoted(item.token)
                                    ? outDriver.parseQuotedLiteral(item.token)
                                    : Numbers.parseLong(item.token);
                        } catch (NumericException e) {
                            return false;
                        }
                    } else {
                        try {
                            v = Numbers.parseLong(item.token);
                        } catch (NumericException e) {
                            return false;
                        }
                    }
                } else if (isFunc(item) && !referencesTimestamp(item)) {
                    final Function bound = parseTimestampBoundFunction(functionParser, item, metadata, executionContext);
                    if (bound == null) {
                        return false;
                    }
                    try {
                        if (!bound.isConstant()) {
                            return false;
                        }
                        if (isTsOut) {
                            if (!checkFunctionCanBeTimestamp(metadata, executionContext, bound)) {
                                return false;
                            }
                            v = getTimestampFromConstFunction(outDriver, bound, item.position, false);
                        } else if (isIntegerType(bound.getType())) {
                            v = bound.getLong(null);
                        } else {
                            return false;
                        }
                    } finally {
                        Misc.free(bound);
                    }
                } else {
                    return false;
                }
                if (v == Numbers.LONG_NULL) {
                    continue;
                }

                intervalScratch.of(v, v);
                final int soundness = foldInvert(tempMonotonicChain, intervalScratch);
                if (soundness == MonotonicTimestampFunction.NONE) {
                    return false;
                }
                if (soundness == MonotonicTimestampFunction.SUPERSET) {
                    allExact = false;
                }
                if (intervalScratch.getLo() <= intervalScratch.getHi()) {
                    tempInvertedIntervals.add(intervalScratch.getLo(), intervalScratch.getHi());
                }
            }

            if (tempInvertedIntervals.size() == 0) {
                model.intersectEmpty();
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            IntervalUtils.sortAndUnionInPlace(tempInvertedIntervals, 0);
            model.intersectStaticIntervals(tempInvertedIntervals);
            if (allExact) {
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            return false;
        } catch (SqlException | CairoException e) {
            return false;
        } finally {
            clearBoundedLongList(tempInvertedIntervals);
            Misc.free(head);
        }
    }

    private boolean analyzeNotBetween(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode notNode,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {

        ExpressionNode node = notNode.rhs;
        ExpressionNode col = node.args.getLast();
        if (col.type != ExpressionNode.LITERAL) {
            return false;
        }
        if (isTimestampOnly && !isTimestamp(col)) {
            return false;
        }
        CharSequence column = translator.translateAlias(col.token);
        if (m.getColumnIndexQuiet(column) == -1) {
            throw SqlException.invalidColumn(col.position, col.token);
        }

        boolean ok = analyzeBetween0(timestampDriver, model, col, node, true, functionParser, metadata, executionContext);
        if (ok) {
            notNode.intrinsicValue = IntrinsicModel.TRUE;
        }
        return ok;
    }

    private boolean analyzeNotEquals(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            boolean canUseIndex,
            TableReader reader
    ) throws SqlException {
        checkNodeValid(node);
        return analyzeNotEquals0(timestampDriver, translator, model, node, node.lhs, node.rhs, m, functionParser, executionContext, canUseIndex, reader)
                || analyzeNotEquals0(timestampDriver, translator, model, node, node.rhs, node.lhs, m, functionParser, executionContext, canUseIndex, reader);
    }

    private boolean analyzeNotEquals0(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            ExpressionNode a,
            ExpressionNode b,
            RecordMetadata m,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        if (nodesEqual(a, b) && a.noLeafs() && b.noLeafs()) {
            if (isTimestampOnly) {
                if (a.type == ExpressionNode.LITERAL && isTimestamp(a)) {
                    model.intersectEmpty();
                    return true;
                }
                return false;
            }
            model.intrinsicValue = IntrinsicModel.FALSE;
            return true;
        }

        if (a.type == ExpressionNode.LITERAL && (b.type == ExpressionNode.CONSTANT || isFunc(b))) {
            if (isTimestamp(a)) {
                if (b.type == ExpressionNode.CONSTANT) {
                    if (isNullKeyword(b.token)) {
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return false;
                    }
                    if (isTimestampOnly && isUnquotedNonLongConstant(b)) {
                        return false;
                    }
                    if (Chars.isQuoted(b.token)) {
                        model.subtractIntervals(b.token, 1, b.token.length() - 1, b.position);
                    } else {
                        try {
                            final long ts = Numbers.parseLong(b.token);
                            model.subtractIntervals(ts, ts);
                        } catch (NumericException e) {
                            throw SqlException.$(b.position, "Invalid date: ").put(b.token);
                        }
                    }
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                Function func = parseTimestampBoundFunction(functionParser, b, m, executionContext);
                if (func == null) {
                    return false;
                }
                try {
                    if (!checkTimestampBoundFunction(m, executionContext, func, b.position)) {
                        final Function ownedFunc = func;
                        func = null;
                        Misc.free(ownedFunc);
                        return false;
                    }
                    final Function ownedFunc = func;
                    func = null;
                    return analyzeTimestampNotEqualsFunction(
                            timestampDriver,
                            model,
                            node,
                            ownedFunc,
                            b.position,
                            functionParser.isLastFunctionNonThrowing()
                    );
                } catch (Throwable th) {
                    Misc.free(func, th);
                    throw th;
                }
            } else {
                if (isTimestampOnly) {
                    return false;
                }
                CharSequence columnName = translator.translateAlias(a.token);
                int index = m.getColumnIndexQuiet(columnName);
                if (index == -1) {
                    throw SqlException.invalidColumn(a.position, a.token);
                }

                switch (ColumnType.tagOf(m.getColumnType(index))) {
                    case ColumnType.VARCHAR:
                    case ColumnType.SYMBOL:
                    case ColumnType.STRING:
                    case ColumnType.LONG:
                    case ColumnType.INT:
                        if (isColumnPreferredOrIndexedAndKeyColumnAllowed(columnName, m, isKeyColumnSuppressed)) {
                            CharSequence value = isNullKeyword(b.token) ? null : unquote(b.token);
                            if (Chars.equalsIgnoreCaseNc(columnName, model.keyColumn)) {
                                if (!isCorrectType(b.type) || isBindVariableOfNonKeyType(b, executionContext)) {
                                    node.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }
                                if (b.type == ExpressionNode.FUNCTION) {
                                    CharSequence testValue = getStrFromFunction(functionParser, b, m, executionContext);
                                    if (!isConstFunction) {
                                        node.intrinsicValue = IntrinsicModel.FALSE;
                                        return false;
                                    }
                                    value = testValue;
                                }

                                if (tempKeyExcludedValues.contains(value)) {
                                    // x not in ('a,'b') and x != 'a' means x not in ('a,'b')
                                    if (value != null) {
                                        int idx = tempKeyExcludedValues.getListIndexOf(value);
                                        // don't mix bind var with literal, push new node to filter
                                        if (isTypeMismatch(tempKeyExcludedValueType.get(idx), b.type)) {
                                            node.intrinsicValue = IntrinsicModel.FALSE;
                                            return false;
                                        }
                                    }
                                    node.intrinsicValue = IntrinsicModel.TRUE;
                                    keyExclNodes.add(node);
                                } else if (tempKeyValues.contains(value)
                                        && (allKeyValuesAreKnown && b.type != ExpressionNode.BIND_VARIABLE)) {
                                    // sets can't be merged if either contains a bind variable
                                    int listIdx;
                                    if (value == null) {
                                        listIdx = tempKeyValues.removeNull();
                                    } else {
                                        int hashIdx = tempKeyValues.keyIndex(value);
                                        listIdx = tempKeyValues.getListIndexAt(hashIdx);
                                        tempKeyValues.removeAt(hashIdx);
                                    }
                                    tempKeyValuePos.removeIndex(listIdx);
                                    tempKeyValueType.removeIndex(listIdx);
                                    removeNodes(b, keyNodes);
                                    node.intrinsicValue = IntrinsicModel.TRUE;

                                    // in set is empty
                                    if (tempKeyValues.size() == 0) {
                                        model.intrinsicValue = IntrinsicModel.FALSE;
                                    }
                                    keyExclNodes.add(node);
                                } else {
                                    addExcludedValue(node, b, value);
                                }
                            } else if (model.keyColumn == null || isMoreSelective(model, m, reader, index)) {
                                if (!isCorrectType(b.type) || isBindVariableOfNonKeyType(b, executionContext)) {
                                    node.intrinsicValue = IntrinsicModel.FALSE;
                                    return false;
                                }
                                if (b.type == ExpressionNode.FUNCTION) {
                                    CharSequence testValue = getStrFromFunction(functionParser, b, m, executionContext);
                                    if (!isConstFunction) {
                                        node.intrinsicValue = IntrinsicModel.FALSE;
                                        return false;
                                    }

                                    value = testValue;
                                }

                                model.keyColumn = columnName;
                                clearKeys();
                                clearExcludedKeys();
                                resetNodes();
                                addExcludedValue(node, b, value);
                                return true;
                            }
                            return true;
                        } else if (Chars.equalsIgnoreCaseNc(columnName, preferredKeyColumn)) {
                            keyExclNodes.add(node);
                            return false;
                        }
                        // fall through
                    default:
                        return false;
                }
            }
        }
        return false;
    }

    private boolean analyzeNotIn(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode notNode,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        ExpressionNode node = notNode.rhs;

        if (node.paramCount < 2) {
            throw SqlException.$(node.position, "Too few arguments for 'in'");
        }

        ExpressionNode col = node.paramCount < 3 ? node.lhs : node.args.getLast();

        if (col.type != ExpressionNode.LITERAL) {
            return false;
        }

        if (isTimestampOnly && !isTimestamp(col)) {
            return false;
        }

        CharSequence column = translator.translateAlias(col.token);

        if (m.getColumnIndexQuiet(column) == -1) {
            throw SqlException.invalidColumn(col.position, col.token);
        }

        boolean ok = analyzeInInterval(timestampDriver, model, col, node, true, functionParser, metadata, executionContext, false);
        if (ok) {
            notNode.intrinsicValue = IntrinsicModel.TRUE;
        } else if (!isTimestampOnly) {
            analyzeNotListOfValues(model, column, m, node, notNode, isKeyColumnSuppressed, reader, functionParser, executionContext);
        }

        return ok;
    }

    private void analyzeNotListOfValues(
            IntrinsicModel model,
            CharSequence columnName,
            RecordMetadata m,
            ExpressionNode node,
            ExpressionNode notNode,
            boolean isKeyColumnSuppressed,
            TableReader reader,
            FunctionParser functionParser,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int columnIndex = m.getColumnIndex(columnName);
        boolean newColumn = true;
        if (isColumnPreferredOrIndexedAndKeyColumnAllowed(columnName, m, isKeyColumnSuppressed)) {
            if (model.keyColumn != null
                    && (newColumn = !Chars.equalsIgnoreCase(model.keyColumn, columnName))
                    && !isMoreSelective(model, m, reader, columnIndex)) {
                return;
            }

            int i = node.paramCount - 1;
            tempKeys.clear();
            tempPos.clear();
            tempType.clear();
            boolean tmpAllKeyExcludedValuesAreKnown = true;

            // collect and analyze values of indexed field
            // if any of values is not an indexed constant - bail out
            if (i == 1) {
                if (node.rhs == null ||
                        (node.rhs.type != ExpressionNode.CONSTANT &&
                                node.rhs.type != ExpressionNode.FUNCTION &&
                                node.rhs.type != ExpressionNode.BIND_VARIABLE) ||
                        isBindVariableOfNonKeyType(node.rhs, executionContext)) {
                    return;
                }
                CharSequence value;

                if (node.rhs.type == ExpressionNode.FUNCTION) {
                    CharSequence testValue = getStrFromFunction(functionParser, node.rhs, m, executionContext);
                    if (!isConstFunction) {
                        node.intrinsicValue = IntrinsicModel.FALSE;
                        return;
                    }
                    value = testValue;
                } else if (isNullKeyword(node.rhs.token)) {
                    value = null;
                } else {
                    value = unquote(node.rhs.token);
                }

                if (tempKeys.add(value)) {
                    tempPos.add(node.position);
                    tempType.add(node.rhs.type);
                    tmpAllKeyExcludedValuesAreKnown = (node.rhs.type != ExpressionNode.BIND_VARIABLE);
                }
            } else {
                for (i--; i > -1; i--) {
                    ExpressionNode c = node.args.getQuick(i);
                    if ((c.type != ExpressionNode.CONSTANT && c.type != ExpressionNode.FUNCTION && c.type != ExpressionNode.BIND_VARIABLE) ||
                            isBindVariableOfNonKeyType(c, executionContext)) {
                        return;
                    }

                    if (isNullKeyword(c.token)) {
                        if (tempKeys.add((CharSequence) null)) {
                            tempPos.add(c.position);
                            tempType.add(c.type);
                        }
                    } else {
                        CharSequence value;

                        if (c.type == ExpressionNode.FUNCTION) {
                            CharSequence testValue = getStrFromFunction(functionParser, c, m, executionContext);
                            if (!isConstFunction) {
                                node.intrinsicValue = IntrinsicModel.FALSE;
                                return;
                            }
                            value = testValue;
                        } else {
                            value = unquote(c.token);
                        }

                        if (!addTempKey(value, c.position, c.type)) {
                            return;
                        }
                        tmpAllKeyExcludedValuesAreKnown &= (c.type != ExpressionNode.BIND_VARIABLE);
                    }
                }
            }

            // clear values if this is new column and reset intrinsic values on nodes associated with old column
            if (newColumn) {
                clearAllKeys();

                model.keyColumn = columnName;
                keyExclNodes.add(notNode);
                notNode.intrinsicValue = IntrinsicModel.TRUE;

                tempKeyExcludedValues.addAll(tempKeys);
                tempKeyExcludedValuePos.addAll(tempPos);
                tempKeyExcludedValueType.addAll(tempType);
                allKeyExcludedValuesAreKnown = tmpAllKeyExcludedValuesAreKnown;

                return;
            }

            if (tempKeyExcludedValues.size() == 0) {
                tempKeyExcludedValues.addAll(tempKeys);
                tempKeyExcludedValuePos.addAll(tempPos);
                tempKeyExcludedValueType.addAll(tempType);
            }

            allKeyExcludedValuesAreKnown &= tmpAllKeyExcludedValuesAreKnown;

            if (model.keySubQuery == null) {
                // calculate sum of values
                if (mergeKeys(model, false)) {
                    keyExclNodes.add(notNode);
                    notNode.intrinsicValue = IntrinsicModel.TRUE;
                }
            }
        }
    }

    private boolean analyzeTimestampEqualsFunction(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            Function func,
            int functionPosition,
            boolean isFuncNonThrowing
    ) throws SqlException {
        try {
            if (func.isConstant()) {
                long value = getTimestampFromConstFunction(timestampDriver, func, functionPosition, true);
                if (value == Numbers.LONG_NULL) {
                    // make it empty set
                    model.intersectEmpty();
                } else {
                    model.intersectIntervals(value, value);
                }
                node.intrinsicValue = IntrinsicModel.TRUE;
                final Function ownedFunc = func;
                func = null;
                Misc.free(ownedFunc);
                return true;
            } else if ((func.isRuntimeConstant()
                    && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, isFuncNonThrowing)))
                    || (!isScanFilterCopy && func.getType() == ColumnType.CURSOR)) {
                final Function ownedFunc = func;
                func = null;
                model.intersectRuntimeTimestamp(ownedFunc, functionPosition);
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            final Function ownedFunc = func;
            func = null;
            Misc.free(ownedFunc);
            return false;
        } catch (Throwable th) {
            Misc.free(func, th);
            throw th;
        }
    }

    private boolean analyzeTimestampGreater(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            boolean equalsTo,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            ExpressionNode compareWithNode
    ) throws SqlException {
        long lo;
        if (compareWithNode.type == ExpressionNode.CONSTANT) {
            if (isNullKeyword(compareWithNode.token)) {
                if (isTimestampOnly) {
                    model.intersectEmpty();
                    return true;
                }
                node.intrinsicValue = IntrinsicModel.FALSE;
                return false;
            }
            if (isTimestampOnly && isUnquotedNonLongConstant(compareWithNode)) {
                return false;
            }
            try {
                lo = parseFullOrPartialDate(timestampDriver, equalsTo, compareWithNode, true);
            } catch (NumericException e) {
                throw SqlException.invalidDate(compareWithNode.token, compareWithNode.position);
            }
            if (!equalsTo && lo == Long.MIN_VALUE) {
                // a strict bound at Long.MAX_VALUE wrapped around during adjustment inside
                // parseFullOrPartialDate; such a bound is just past the timestamp domain
                // and matches nothing
                model.intersectEmpty();
            } else {
                model.intersectIntervals(lo, Long.MAX_VALUE);
            }
            node.intrinsicValue = IntrinsicModel.TRUE;
            return true;
        } else if (isFunc(compareWithNode)) {
            Function func = parseTimestampBoundFunction(functionParser, compareWithNode, metadata, executionContext);
            if (func == null) {
                return false;
            }
            try {
                if (!checkTimestampBoundFunction(metadata, executionContext, func, compareWithNode.position)) {
                    final Function ownedFunc = func;
                    func = null;
                    Misc.free(ownedFunc);
                    return false;
                }
                if (func.isConstant()) {
                    lo = getTimestampFromConstFunction(timestampDriver, func, compareWithNode.position, false);
                    if (lo == Numbers.LONG_NULL) {
                        // make it empty set
                        model.intersectEmpty();
                    } else if (!equalsTo && lo == Long.MAX_VALUE) {
                        // a strict bound just past the timestamp domain matches nothing;
                        // lo + 1 would wrap around to Long.MIN_VALUE and select every row
                        model.intersectEmpty();
                    } else {
                        model.intersectIntervals(lo + adjustComparison(equalsTo, true), Long.MAX_VALUE);
                    }
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    final Function ownedFunc = func;
                    func = null;
                    Misc.free(ownedFunc);
                    return true;
                } else if (func.isRuntimeConstant()
                        && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, functionParser.isLastFunctionNonThrowing()))) {
                    final Function ownedFunc = func;
                    func = null;
                    model.intersectIntervals(ownedFunc, Long.MAX_VALUE, adjustComparison(equalsTo, true), compareWithNode.position);
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                final Function ownedFunc = func;
                func = null;
                Misc.free(ownedFunc);
            } catch (Throwable th) {
                Misc.free(func, th);
                throw th;
            }
        } else if (!isScanFilterCopy && compareWithNode.type == ExpressionNode.QUERY) {
            // special case for ts > (<subquery>) and similar cases
            if (isTimestampOnly) {
                if (scalarBoundDepth >= MAX_SPECULATIVE_SCALAR_BOUND_DEPTH) {
                    return false;
                }
                scalarBoundSpeculated = true;
            }
            Function func = parseScalarSubQueryBound(compareWithNode, functionParser, metadata, executionContext);
            try {
                if (checkCursorFunctionReturnsSingleTimestamp(func)) {
                    if (isTimestampOnly) {
                        final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(func, compareWithNode.position);
                        func = null;
                        shareScalarSubQueryBound(ssf, compareWithNode);
                        model.intersectIntervals(ssf, Long.MAX_VALUE, adjustComparison(equalsTo, true), compareWithNode.position);
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    }
                    final Function ownedFunc = func;
                    func = null;
                    model.intersectIntervals(ownedFunc, Long.MAX_VALUE, adjustComparison(equalsTo, true), compareWithNode.position);
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                final Function ownedFunc = func;
                func = null;
                if (isTimestampOnly) {
                    parkDeclinedScalarBound(ownedFunc, compareWithNode);
                } else {
                    Misc.free(ownedFunc);
                }
            } catch (Throwable th) {
                Misc.free(func);
                throw th;
            }
        }
        return false;
    }

    private boolean analyzeTimestampLess(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            boolean equalsTo,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            ExpressionNode compareWithNode
    ) throws SqlException {
        if (compareWithNode.type == ExpressionNode.CONSTANT) {
            if (isNullKeyword(compareWithNode.token)) {
                if (isTimestampOnly) {
                    model.intersectEmpty();
                    return true;
                }
                node.intrinsicValue = IntrinsicModel.FALSE;
                return false;
            }
            if (isTimestampOnly && isUnquotedNonLongConstant(compareWithNode)) {
                return false;
            }
            try {
                long hi = parseFullOrPartialDate(timestampDriver, equalsTo, compareWithNode, false);
                model.intersectIntervals(Long.MIN_VALUE, hi);
                node.intrinsicValue = IntrinsicModel.TRUE;
            } catch (NumericException e) {
                throw SqlException.invalidDate(compareWithNode.token, compareWithNode.position);
            }
            return true;
        } else if (isFunc(compareWithNode)) {
            Function func = parseTimestampBoundFunction(functionParser, compareWithNode, metadata, executionContext);
            if (func == null) {
                return false;
            }
            try {
                if (!checkTimestampBoundFunction(metadata, executionContext, func, compareWithNode.position)) {
                    final Function ownedFunc = func;
                    func = null;
                    Misc.free(ownedFunc);
                    return false;
                }
                if (func.isConstant()) {
                    long hi = getTimestampFromConstFunction(timestampDriver, func, compareWithNode.position, false);
                    if (hi == Numbers.LONG_NULL) {
                        model.intersectEmpty();
                    } else {
                        model.intersectIntervals(Long.MIN_VALUE, hi + adjustComparison(equalsTo, false));
                    }
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    final Function ownedFunc = func;
                    func = null;
                    Misc.free(ownedFunc);
                    return true;
                } else if (func.isRuntimeConstant()
                        && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, functionParser.isLastFunctionNonThrowing()))) {
                    final Function ownedFunc = func;
                    func = null;
                    model.intersectIntervals(Long.MIN_VALUE, ownedFunc, adjustComparison(equalsTo, false), compareWithNode.position);
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                final Function ownedFunc = func;
                func = null;
                Misc.free(ownedFunc);
            } catch (Throwable th) {
                Misc.free(func, th);
                throw th;
            }
        } else if (!isScanFilterCopy && compareWithNode.type == ExpressionNode.QUERY) {
            // special case for ts < (<subquery>) and similar cases
            if (isTimestampOnly) {
                if (scalarBoundDepth >= MAX_SPECULATIVE_SCALAR_BOUND_DEPTH) {
                    return false;
                }
                scalarBoundSpeculated = true;
            }
            Function func = parseScalarSubQueryBound(compareWithNode, functionParser, metadata, executionContext);
            try {
                if (checkCursorFunctionReturnsSingleTimestamp(func)) {
                    if (isTimestampOnly) {
                        final ScalarSubQueryTimestampFunction ssf = new ScalarSubQueryTimestampFunction(func, compareWithNode.position);
                        func = null;
                        shareScalarSubQueryBound(ssf, compareWithNode);
                        model.intersectIntervals(Long.MIN_VALUE, ssf, adjustComparison(equalsTo, false), compareWithNode.position);
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        return true;
                    }
                    final Function ownedFunc = func;
                    func = null;
                    model.intersectIntervals(Long.MIN_VALUE, ownedFunc, adjustComparison(equalsTo, false), compareWithNode.position);
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    return true;
                }
                final Function ownedFunc = func;
                func = null;
                if (isTimestampOnly) {
                    parkDeclinedScalarBound(ownedFunc, compareWithNode);
                } else {
                    Misc.free(ownedFunc);
                }
            } catch (Throwable th) {
                Misc.free(func);
                throw th;
            }
        }
        return false;
    }

    private boolean analyzeTimestampNotEqualsFunction(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            ExpressionNode node,
            Function func,
            int functionPosition,
            boolean isFuncNonThrowing
    ) throws SqlException {
        try {
            if (func.isConstant()) {
                long value = getTimestampFromConstFunction(timestampDriver, func, functionPosition, true);
                model.subtractIntervals(value, value);
                node.intrinsicValue = IntrinsicModel.TRUE;
                final Function ownedFunc = func;
                func = null;
                Misc.free(ownedFunc);
                return true;
            } else if (func.isRuntimeConstant()
                    && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, isFuncNonThrowing))) {
                final Function ownedFunc = func;
                func = null;
                model.subtractEquals(ownedFunc, functionPosition);
                node.intrinsicValue = IntrinsicModel.TRUE;
                return true;
            }
            final Function ownedFunc = func;
            func = null;
            Misc.free(ownedFunc);
            return false;
        } catch (Throwable th) {
            Misc.free(func, th);
            throw th;
        }
    }

    private void applyKeyExclusions(
            AliasTranslator translator,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            IntrinsicModel model
    ) throws SqlException {
        if (model.keySubQuery != null) {
            resetExcludedNodes();
            clearExcludedKeys();
        } else if (model.keyColumn != null && tempKeyValues.size() > 0 && keyExclNodes.size() > 0) {
            if (allKeyValuesAreKnown && allKeyExcludedValuesAreKnown) {
                OUT:
                for (int i = 0, n = keyExclNodes.size(); i < n; i++) {
                    ExpressionNode parent = keyExclNodes.getQuick(i);

                    ExpressionNode node = isNotKeyword(parent.token) ? parent.rhs : parent;
                    // this could either be '=' or 'in'

                    if (node.paramCount == 2) {
                        ExpressionNode col;
                        ExpressionNode val;

                        if (node.lhs.type == ExpressionNode.LITERAL) {
                            col = node.lhs;
                            val = node.rhs;
                        } else {
                            col = node.rhs;
                            val = node.lhs;
                        }

                        final CharSequence column = translator.translateAlias(col.token);
                        if (Chars.equalsIgnoreCase(column, model.keyColumn)) {
                            excludeKeyValue(model, functionParser, metadata, executionContext, val);
                            parent.intrinsicValue = IntrinsicModel.TRUE;
                            if (model.intrinsicValue == IntrinsicModel.FALSE) {
                                break;
                            }
                        }
                    }

                    if (node.paramCount > 2) {
                        ExpressionNode col = node.args.getQuick(node.paramCount - 1);
                        final CharSequence column = translator.translateAlias(col.token);
                        if (Chars.equalsIgnoreCase(column, model.keyColumn)) {
                            for (int j = node.paramCount - 2; j > -1; j--) {
                                ExpressionNode val = node.args.getQuick(j);
                                excludeKeyValue(model, functionParser, metadata, executionContext, val);
                                if (model.intrinsicValue == IntrinsicModel.FALSE) {
                                    break OUT;
                                }
                            }
                            parent.intrinsicValue = IntrinsicModel.TRUE;
                        }
                    }
                }
            }

            // sql code generator assumes only one set has items so clear NOT IN set
            if (tempKeyValues.size() > 0 && tempKeyExcludedValues.size() > 0) {
                // if both sets are constant values it's fine but
                // if any set contains bind variables then we've to push not in set to filter
                if (!allKeyValuesAreKnown || !allKeyExcludedValuesAreKnown) {
                    resetExcludedNodes();
                }
                clearExcludedKeys();
                allKeyExcludedValuesAreKnown = true;

            }
        }
        model.keyExcludedNodes.addAll(keyExclNodes);
        keyExclNodes.clear();
    }

    private boolean checkCursorFunctionReturnsSingleTimestamp(Function function) {
        final RecordCursorFactory factory = function.getRecordCursorFactory();
        if (factory != null) {
            final RecordMetadata metadata = factory.getMetadata();
            return metadata.getColumnCount() == 1 && ColumnType.isTimestamp(metadata.getColumnType(0));
        }
        return false;
    }

    private boolean checkFunctionCanBeInterval(Function function) {
        return ColumnType.isInterval(function.getType());
    }

    private boolean checkFunctionCanBeStrInterval(SqlExecutionContext executionContext, Function function) {
        int type = function.getType();
        if (ColumnType.isUndefined(type)) {
            try {
                function.assignType(ColumnType.STRING, executionContext.getBindVariableService());
            } catch (Throwable e) {
                return false;
            }
            return true;
        }
        return ColumnType.isString(type) || ColumnType.isVarchar(type);
    }

    private void checkFunctionCanBeTimestamp(
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            Function function,
            int functionPosition
    ) throws SqlException {
        if (ColumnType.isUndefined(function.getType())) {
            int timestampType = metadata.getColumnType(metadata.getTimestampIndex());
            function.assignType(timestampType, executionContext.getBindVariableService());
        } else if (!canCastToTimestamp(function.getType())) {
            throw SqlException.invalidDate(functionPosition);
        }
    }

    private boolean checkFunctionCanBeTimestamp(
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            Function function
    ) {
        if (ColumnType.isUndefined(function.getType())) {
            try {
                int timestampType = metadata.getColumnType(metadata.getTimestampIndex());
                function.assignType(timestampType, executionContext.getBindVariableService());
            } catch (Throwable ignored) {
                return false;
            }
            return true;
        } else {
            return canCastToTimestamp(function.getType());
        }
    }

    private boolean checkTimestampBoundFunction(
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            Function function,
            int functionPosition
    ) throws SqlException {
        if (isTimestampOnly) {
            return checkFunctionCanBeTimestamp(metadata, executionContext, function);
        }
        checkFunctionCanBeTimestamp(metadata, executionContext, function, functionPosition);
        return true;
    }

    private void clearAllKeys() {
        clearKeys();
        revertNodes(keyNodes);
        clearExcludedKeys();
        revertNodes(keyExclNodes);
    }

    private void clearExcludedKeys() {
        tempKeyExcludedValues.clear();
        tempKeyExcludedValuePos.clear();
        tempKeyExcludedValueType.clear();
        allKeyExcludedValuesAreKnown = true;
    }

    private void clearKeys() {
        tempKeyValues.clear();
        tempKeyValuePos.clear();
        tempKeyValueType.clear();
        allKeyValuesAreKnown = true;
    }

    private void restoreStateFrom(SavedState state) {
        timestamp = state.timestamp;
        isTimestampOnly = state.isTimestampOnly;
        hasAndOffsetInOr = state.hasAndOffsetInOr;
        lastBetweenSharedFunc = state.lastBetweenSharedFunc;
        preferredKeyColumn = state.preferredKeyColumn;
        expressionNodePool = state.expressionNodePool;
        noIndex = state.noIndex;
        isConstFunction = state.isConstFunction;
        isInsideAndOffset = state.isInsideAndOffset;
        isScanFilterCopy = state.isScanFilterCopy;
        scalarBoundSpeculated = state.scalarBoundSpeculated;
        useIndexedSymbolFilters = state.useIndexedSymbolFilters;
        resolvedBoundConst = state.resolvedBoundConst;
        resolvedBoundFunc = state.resolvedBoundFunc;
        allKeyValuesAreKnown = state.allKeyValuesAreKnown;
        allKeyExcludedValuesAreKnown = state.allKeyExcludedValuesAreKnown;
        stack.clear();
        stack.addAll(state.stack);
        flattenStack.clear();
        flattenStack.addAll(state.flattenStack);
        keyNodes.clear();
        keyNodes.addAll(state.keyNodes);
        keyExclNodes.clear();
        keyExclNodes.addAll(state.keyExclNodes);
        orTreeNodes.clear();
        orTreeNodes.addAll(state.orTreeNodes);
        sharedBoundFuncs.clear();
        sharedBoundFuncs.addAll(state.sharedBoundFuncs);
        sharedBoundNodes.clear();
        sharedBoundNodes.addAll(state.sharedBoundNodes);
        tempNodes.clear();
        tempNodes.addAll(state.tempNodes);
        tempMonotonicChain.clear();
        tempMonotonicChain.addAll(state.tempMonotonicChain);
        tmpFunctions.clear();
        tmpFunctions.addAll(state.tmpFunctions);
        tempInIntervals.clear();
        tempInIntervals.addAll(state.tempInIntervals);
        tempInvertedIntervals.clear();
        tempInvertedIntervals.addAll(state.tempInvertedIntervals);
        tempKeys.clear();
        tempKeys.addAll(state.tempKeys);
        tempK.clear();
        tempK.addAll(state.tempK);
        tempKeyValues.clear();
        tempKeyValues.addAll(state.tempKeyValues);
        tempKeyExcludedValues.clear();
        tempKeyExcludedValues.addAll(state.tempKeyExcludedValues);
        tempPos.clear();
        tempPos.addAll(state.tempPos);
        tempType.clear();
        tempType.addAll(state.tempType);
        tempP.clear();
        tempP.addAll(state.tempP);
        tempT.clear();
        tempT.addAll(state.tempT);
        tempKeyValuePos.clear();
        tempKeyValuePos.addAll(state.tempKeyValuePos);
        tempKeyValueType.clear();
        tempKeyValueType.addAll(state.tempKeyValueType);
        tempKeyExcludedValuePos.clear();
        tempKeyExcludedValuePos.addAll(state.tempKeyExcludedValuePos);
        tempKeyExcludedValueType.clear();
        tempKeyExcludedValueType.addAll(state.tempKeyExcludedValueType);
        state.clear();
    }

    private void saveStateInto(SavedState state) {
        state.timestamp = timestamp;
        state.isTimestampOnly = isTimestampOnly;
        state.hasAndOffsetInOr = hasAndOffsetInOr;
        state.lastBetweenSharedFunc = lastBetweenSharedFunc;
        state.preferredKeyColumn = preferredKeyColumn;
        state.expressionNodePool = expressionNodePool;
        state.noIndex = noIndex;
        state.isConstFunction = isConstFunction;
        state.isInsideAndOffset = isInsideAndOffset;
        state.isScanFilterCopy = isScanFilterCopy;
        state.scalarBoundSpeculated = scalarBoundSpeculated;
        state.useIndexedSymbolFilters = useIndexedSymbolFilters;
        state.resolvedBoundConst = resolvedBoundConst;
        state.resolvedBoundFunc = resolvedBoundFunc;
        state.allKeyValuesAreKnown = allKeyValuesAreKnown;
        state.allKeyExcludedValuesAreKnown = allKeyExcludedValuesAreKnown;
        state.stack.clear();
        state.stack.addAll(stack);
        state.flattenStack.clear();
        state.flattenStack.addAll(flattenStack);
        state.keyNodes.clear();
        state.keyNodes.addAll(keyNodes);
        state.keyExclNodes.clear();
        state.keyExclNodes.addAll(keyExclNodes);
        state.orTreeNodes.clear();
        state.orTreeNodes.addAll(orTreeNodes);
        state.sharedBoundFuncs.clear();
        state.sharedBoundFuncs.addAll(sharedBoundFuncs);
        state.sharedBoundNodes.clear();
        state.sharedBoundNodes.addAll(sharedBoundNodes);
        state.tempNodes.clear();
        state.tempNodes.addAll(tempNodes);
        state.tempMonotonicChain.clear();
        state.tempMonotonicChain.addAll(tempMonotonicChain);
        state.tmpFunctions.clear();
        state.tmpFunctions.addAll(tmpFunctions);
        state.tempInIntervals.clear();
        state.tempInIntervals.addAll(tempInIntervals);
        state.tempInvertedIntervals.clear();
        state.tempInvertedIntervals.addAll(tempInvertedIntervals);
        state.tempKeys.clear();
        state.tempKeys.addAll(tempKeys);
        state.tempK.clear();
        state.tempK.addAll(tempK);
        state.tempKeyValues.clear();
        state.tempKeyValues.addAll(tempKeyValues);
        state.tempKeyExcludedValues.clear();
        state.tempKeyExcludedValues.addAll(tempKeyExcludedValues);
        state.tempPos.clear();
        state.tempPos.addAll(tempPos);
        state.tempType.clear();
        state.tempType.addAll(tempType);
        state.tempP.clear();
        state.tempP.addAll(tempP);
        state.tempT.clear();
        state.tempT.addAll(tempT);
        state.tempKeyValuePos.clear();
        state.tempKeyValuePos.addAll(tempKeyValuePos);
        state.tempKeyValueType.clear();
        state.tempKeyValueType.addAll(tempKeyValueType);
        state.tempKeyExcludedValuePos.clear();
        state.tempKeyExcludedValuePos.addAll(tempKeyExcludedValuePos);
        state.tempKeyExcludedValueType.clear();
        state.tempKeyExcludedValueType.addAll(tempKeyExcludedValueType);
    }

    // removes nodes extracted into special symbol/key, timestamp, or within filters from given node
    private ExpressionNode collapseIntrinsicNodes(ExpressionNode node, boolean isOrCollapsed) {
        if (node == null || node.intrinsicValue == IntrinsicModel.TRUE) {
            return null;
        }
        if (node.lhs == null && node.rhs == null) {
            return collapseNulls0(node, isOrCollapsed);
        }
        ExpressionNode cur = node;
        try {
            outer:
            for (; ; ) {
                for (; ; ) {
                    final ExpressionNode lhs = collapseNulls0(cur.lhs, isOrCollapsed);
                    if (lhs != null && lhs.intrinsicValue != IntrinsicModel.TRUE) {
                        if (lhs.lhs == null && lhs.rhs == null) {
                            cur.lhs = collapseNulls0(lhs, isOrCollapsed);
                            break;
                        }
                        nodeSearchStack.push(cur);
                        nodeSearchState.add(0);
                        cur = lhs;
                    } else {
                        cur.lhs = null;
                        break;
                    }
                }
                for (; ; ) {
                    final ExpressionNode rhs = collapseNulls0(cur.rhs, isOrCollapsed);
                    if (rhs != null && rhs.intrinsicValue != IntrinsicModel.TRUE) {
                        if (rhs.lhs == null && rhs.rhs == null) {
                            cur.rhs = collapseNulls0(rhs, isOrCollapsed);
                        } else {
                            nodeSearchStack.push(cur);
                            nodeSearchState.add(1);
                            cur = rhs;
                            continue outer;
                        }
                    } else {
                        cur.rhs = null;
                    }
                    ExpressionNode result = collapseNulls0(cur, isOrCollapsed);
                    for (; ; ) {
                        final int topIdx = nodeSearchState.size() - 1;
                        if (topIdx < 0) {
                            return result;
                        }
                        final int state = nodeSearchState.getQuick(topIdx);
                        nodeSearchState.setPos(topIdx);
                        cur = nodeSearchStack.pop();
                        if (state == 0) {
                            cur.lhs = result;
                            break;
                        }
                        cur.rhs = result;
                        result = collapseNulls0(cur, isOrCollapsed);
                    }
                }
            }
        } finally {
            clearNodeSearchStack();
        }
    }

    private ExpressionNode collapseNulls0(ExpressionNode node, boolean isOrCollapsed) {
        if (node == null || node.intrinsicValue == IntrinsicModel.TRUE) {
            return null;
        }
        // Columns named "and" or "or" are LITERAL nodes without operands; collapsing them as
        // logical operators would replace them with a missing operand and drop them from the filter.
        if (node.queryModel == null
                && node.type != ExpressionNode.LITERAL
                && (isAndKeyword(node.token) || (isOrCollapsed && isOrKeyword(node.token)))) {
            if (node.lhs == null || node.lhs.intrinsicValue == IntrinsicModel.TRUE) {
                return node.rhs;
            }
            if (node.rhs == null || node.rhs.intrinsicValue == IntrinsicModel.TRUE) {
                return node.lhs;
            }
        }
        return node;
    }

    /**
     * Compiles {@code operandNode} and, when it bottoms out at the designated timestamp through a
     * (possibly empty) chain of {@link MonotonicTimestampFunction}s, returns the compiled head (the
     * caller owns it and must free it) with {@link #tempMonotonicChain} populated outermost-first. An
     * empty chain means the operand compiles to the bare designated timestamp (a no-op wrapper).
     * Returns null otherwise, freeing any partial compilation. Recognition is speculative: anything
     * that fails to compile is simply not a monotonic-timestamp chain.
     */
    private Function compileMonotonicChain(
            ExpressionNode operandNode,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) {
        if (operandNode == null || operandNode.type == ExpressionNode.LITERAL || !referencesTimestamp(operandNode) || containsSubQuery(operandNode)) {
            return null;
        }
        final Function head;
        try {
            head = functionParser.parseFunction(operandNode, metadata, executionContext);
        } catch (SqlException | CairoException e) {
            return null;
        }
        final int outType = head.getType();
        if (!ColumnType.isTimestamp(outType) && !ColumnType.isInt(outType) && outType != ColumnType.LONG) {
            Misc.free(head);
            return null;
        }
        tempMonotonicChain.clear();
        Function f = head;
        while (f instanceof MonotonicTimestampFunction m) {
            tempMonotonicChain.add(m);
            f = m.getTimestampArg();
        }
        final ColumnFunction col = ColumnFunction.unwrap(f);
        if (col == null || !Chars.equalsIgnoreCase(metadata.getColumnName(col.getColumnIndex()), timestamp)) {
            Misc.free(head);
            return null;
        }
        return head;
    }

    private boolean containsSubQuery(@Nullable ExpressionNode node) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.QUERY || node.queryModel != null) {
            return true;
        }
        if (node.lhs == null && node.rhs == null && node.args.size() == 0) {
            return false;
        }
        ExpressionNode cur = node;
        try {
            while (cur != null) {
                if (cur.type == ExpressionNode.QUERY || cur.queryModel != null) {
                    return true;
                }
                ExpressionNode next = null;
                final ObjList<ExpressionNode> args = cur.args;
                final int argCount = args.size();
                if (argCount > 0) {
                    for (int i = argCount - 1; i >= 0; i--) {
                        final ExpressionNode arg = args.getQuick(i);
                        if (arg == null) {
                            continue;
                        }
                        if (arg.type == ExpressionNode.QUERY || arg.queryModel != null) {
                            return true;
                        }
                        if (arg.lhs != null || arg.rhs != null || arg.args.size() > 0) {
                            if (next != null) {
                                nodeSearchStack.push(next);
                            }
                            next = arg;
                        }
                    }
                }
                final ExpressionNode rhs = cur.rhs;
                if (rhs != null) {
                    if (rhs.type == ExpressionNode.QUERY || rhs.queryModel != null) {
                        return true;
                    }
                    if (rhs.lhs != null || rhs.rhs != null || rhs.args.size() > 0) {
                        if (next != null) {
                            nodeSearchStack.push(next);
                        }
                        next = rhs;
                    }
                }
                final ExpressionNode lhs = cur.lhs;
                if (lhs != null) {
                    if (lhs.type == ExpressionNode.QUERY || lhs.queryModel != null) {
                        return true;
                    }
                    if (lhs.lhs != null || lhs.rhs != null || lhs.args.size() > 0) {
                        if (next != null) {
                            nodeSearchStack.push(next);
                        }
                        next = lhs;
                    }
                }
                cur = next != null ? next : nodeSearchStack.pop();
            }
            return false;
        } finally {
            clearNodeSearchStack();
        }
    }

    private Function createKeyValueBindVariable(
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            int position,
            CharSequence value,
            int expressionType
    ) throws SqlException {
        final Function func = functionParser.createBindVariable(executionContext, position, value, expressionType);
        if (func.isRuntimeConstant() && ColumnType.isUndefined(func.getType())) {
            func.assignType(ColumnType.STRING, executionContext.getBindVariableService());
        }
        func.init(null, executionContext);
        return func;
    }

    private void createKeyValueBindVariables(
            IntrinsicModel model,
            FunctionParser functionParser,
            SqlExecutionContext executionContext
    ) throws SqlException {
        for (int i = 0, n = tempKeyValues.size(); i < n; i++) {
            final Function func = createKeyValueBindVariable(
                    functionParser,
                    executionContext,
                    tempKeyValuePos.getQuick(i),
                    tempKeyValues.get(i),
                    tempKeyValueType.get(i)
            );
            model.keyValueFuncs.add(func);
        }
        clearKeys();

        for (int i = 0, n = tempKeyExcludedValues.size(); i < n; i++) {
            final Function func = createKeyValueBindVariable(
                    functionParser,
                    executionContext,
                    tempKeyExcludedValuePos.getQuick(i),
                    tempKeyExcludedValues.get(i),
                    tempKeyExcludedValueType.get(i)
            );
            model.keyExcludedValueFuncs.add(func);
        }
        model.keyExcludedNodes.addAll(keyExclNodes);
        clearExcludedKeys();
    }

    private void excludeKeyValue(IntrinsicModel model, FunctionParser functionParser, RecordMetadata m, SqlExecutionContext executionContext, ExpressionNode val) throws SqlException {
        int index;
        if (isNullKeyword(val.token)) {
            index = tempKeyValues.removeNull();
            if (index > -1) {
                tempKeyValuePos.removeIndex(index);
                tempKeyValueType.removeIndex(index);
            }
        } else if (isCorrectType(val.type)) {
            int keyIndex;

            if (val.type == ExpressionNode.FUNCTION) {
                CharSequence result = getStrFromFunction(functionParser, val, m, executionContext);
                if (!isConstFunction) {
                    return;
                }
                if (result != null) {
                    keyIndex = tempKeyValues.keyIndex(result);
                } else {
                    keyIndex = 0;
                    index = tempKeyValues.removeNull();
                    if (index > -1) {
                        tempKeyValuePos.removeIndex(index);
                        tempKeyValueType.removeIndex(index);
                    }
                }
            } else {
                keyIndex = tempKeyValues.keyIndex(unquote(val.token));
            }

            if (keyIndex < 0) {
                index = tempKeyValues.getListIndexAt(keyIndex);
                tempKeyValues.removeAt(keyIndex);
                tempKeyValuePos.removeIndex(index);
                tempKeyValueType.removeIndex(index);
            }
        }

        if (tempKeyValues.size() == 0) {
            model.intrinsicValue = IntrinsicModel.FALSE;
        }
    }

    private boolean areAllSharedBoundsStable(int mark) {
        for (int i = mark, n = sharedBoundFuncs.size(); i < n; i++) {
            if (!sharedBoundFuncs.getQuick(i).isStableWithinExecution()) {
                return false;
            }
        }
        return true;
    }

    private void clearSharedBoundHolders(int mark) {
        for (int i = sharedBoundFuncs.size() - 1; i >= mark; i--) {
            final ScalarSubQueryTimestampFunction ssf = sharedBoundFuncs.getQuick(i);
            final ExpressionNode boundNode = sharedBoundNodes.getQuick(i);
            ssf.setPublishHolder(null);
            if (boundNode != null) {
                boundNode.scalarBoundHolder = null;
            }
        }
        sharedBoundFuncs.setPos(mark);
        sharedBoundNodes.setPos(mark);
    }

    /**
     * Recursively extracts designated-timestamp intervals from an arbitrary {@code AND}/{@code OR}
     * subtree into {@code childModel} while running in {@code isTimestampOnly} mode.
     * Same-operator chains are flattened iteratively so deep flat chains use O(1) recursion depth,
     * while strict {@code AND}/{@code OR} alternation is capped at {@link #MAX_OR_TREE_DEPTH}.
     */
    private int extractTimestampSubtree(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel childModel,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable TableReader reader,
            int depth
    ) throws SqlException {
        if (node == null || depth > MAX_OR_TREE_DEPTH) {
            return BRANCH_UNCONSTRAINED;
        }
        final boolean prevIsScanFilterCopy = isScanFilterCopy;
        if (node.scanFilterCopyKind != ExpressionNode.SCAN_FILTER_COPY_NONE) {
            isScanFilterCopy = true;
        }
        try {
            if (isAndOperator(node)) {
                if (childModel.hasIntervalFilters()) {
                    // A nested AND stopped flattening (scanFilterCopyKind != NONE) while the
                    // enclosing AND already populated childModel. Evaluate it in its own model so
                    // clearing/rolling back the nested AND can never wipe enclosing intervals or
                    // turn the outer AND into a tautology.
                    final IntrinsicModel nestedModel = models.next();
                    nestedModel.of(
                            timestampTypeOf(m, reader),
                            partitionByOf(reader),
                            executionContext.getCairoEngine().getConfiguration()
                    );
                    final int nestedSharedMark = sharedBoundFuncs.size();
                    try {
                        final int nestedOutcome = extractTimestampSubtree(
                                timestampDriver,
                                translator,
                                nestedModel,
                                node,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                reader,
                                depth
                        );
                        switch (nestedOutcome) {
                            case BRANCH_EXACT, BRANCH_SUPERSET -> {
                                childModel.intersectModel(nestedModel);
                                if (childModel.isEmptyIntervalSet()) {
                                    rollbackSharedBounds(nestedSharedMark);
                                    childModel.intersectEmpty();
                                    return nestedOutcome == BRANCH_EXACT ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                                }
                                return nestedOutcome;
                            }
                            case BRANCH_EMPTY_EXACT, BRANCH_EMPTY_INEXACT -> {
                                rollbackSharedBounds(nestedSharedMark);
                                nestedModel.clearIntervalFilters();
                                childModel.intersectEmpty();
                                return nestedOutcome;
                            }
                            case BRANCH_TAUTOLOGY_EXACT -> {
                                rollbackSharedBounds(nestedSharedMark);
                                nestedModel.clearIntervalFilters();
                                return BRANCH_TAUTOLOGY_EXACT;
                            }
                            default -> {
                                rollbackSharedBounds(nestedSharedMark);
                                nestedModel.clearIntervalFilters();
                                return BRANCH_UNCONSTRAINED;
                            }
                        }
                    } catch (Throwable th) {
                        rollbackSharedBounds(nestedSharedMark);
                        nestedModel.clearIntervalFilters(th);
                        throw th;
                    } finally {
                        try {
                            nestedModel.clear();
                        } finally {
                            models.release(nestedModel);
                        }
                    }
                }
                final int sliceStart = orTreeNodes.size();
                final int sharedBoundMark = sharedBoundFuncs.size();
                flattenSameOperatorChain(node, false);
                final int sliceEnd = orTreeNodes.size();
                try {
                    boolean allExact = true;
                    boolean anyEmpty = false;
                    boolean anyConstrained = false;
                    boolean anyTautology = false;
                    for (int i = sliceStart; i < sliceEnd; i++) {
                        final ExpressionNode conjunct = orTreeNodes.getQuick(i);
                        final int outcome = extractTimestampSubtree(
                                timestampDriver,
                                translator,
                                childModel,
                                conjunct,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                reader,
                                depth + 1
                        );
                        switch (outcome) {
                            case BRANCH_EXACT -> anyConstrained = true;
                            case BRANCH_SUPERSET -> {
                                anyConstrained = true;
                                allExact = false;
                            }
                            case BRANCH_EMPTY_EXACT -> anyEmpty = true;
                            case BRANCH_EMPTY_INEXACT -> {
                                anyEmpty = true;
                                allExact = false;
                            }
                            case BRANCH_TAUTOLOGY_EXACT -> anyTautology = true;
                            default -> allExact = false;
                        }
                        if (childModel.isEmptyIntervalSet() || childModel.intrinsicValue == IntrinsicModel.FALSE) {
                            anyEmpty = true;
                        }
                    }
                    if (anyEmpty || childModel.isEmptyIntervalSet()) {
                        rollbackSharedBounds(sharedBoundMark);
                        childModel.clearIntervalFilters();
                        childModel.intersectEmpty();
                        return allExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }
                    if (!anyConstrained || !childModel.hasIntervalFilters()) {
                        rollbackSharedBounds(sharedBoundMark);
                        childModel.clearIntervalFilters();
                        return (allExact && anyTautology) ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }
                    return allExact ? BRANCH_EXACT : BRANCH_SUPERSET;
                } finally {
                    orTreeNodes.setPos(sliceStart);
                }
            }

            if (isOrOperator(node)) {
                final int sliceStart = orTreeNodes.size();
                final int sharedBoundMark = sharedBoundFuncs.size();
                flattenSameOperatorChain(node, true);
                final int sliceEnd = orTreeNodes.size();
                // Bail out early if any branch does not reference the designated timestamp at all:
                // that branch is guaranteed unconstrained, so skip parsing earlier branches.
                for (int i = sliceStart; i < sliceEnd; i++) {
                    if (!referencesTimestamp(orTreeNodes.getQuick(i))) {
                        orTreeNodes.setPos(sliceStart);
                        return BRANCH_UNCONSTRAINED;
                    }
                }
                final int timestampType = timestampTypeOf(m, reader);
                final int partitionBy = partitionByOf(reader);
                final CairoConfiguration cfg = executionContext.getCairoEngine().getConfiguration();
                final IntrinsicModel orModel = models.next();
                orModel.of(timestampType, partitionBy, cfg);
                final IntrinsicModel branchModel = models.next();
                branchModel.of(timestampType, partitionBy, cfg);
                boolean merged = false;
                try {
                    boolean allExact = true;
                    boolean anyNonEmpty = false;
                    boolean anyTautology = false;
                    for (int i = sliceStart; i < sliceEnd; i++) {
                        final ExpressionNode branch = orTreeNodes.getQuick(i);
                        branchModel.clear();
                        final int outcome = extractTimestampSubtree(
                                timestampDriver,
                                translator,
                                branchModel,
                                branch,
                                m,
                                functionParser,
                                metadata,
                                executionContext,
                                reader,
                                depth + 1
                        );
                        switch (outcome) {
                            case BRANCH_EMPTY_EXACT -> branchModel.clearIntervalFilters();
                            case BRANCH_EMPTY_INEXACT -> {
                                branchModel.clearIntervalFilters();
                                allExact = false;
                            }
                            case BRANCH_TAUTOLOGY_EXACT -> {
                                branchModel.clearIntervalFilters();
                                anyTautology = true;
                            }
                            case BRANCH_EXACT -> {
                                anyNonEmpty = true;
                                if (anyTautology) {
                                    branchModel.clearIntervalFilters();
                                } else {
                                    orModel.appendOrBranch(branchModel, node.position);
                                }
                            }
                            case BRANCH_SUPERSET -> {
                                anyNonEmpty = true;
                                allExact = false;
                                if (anyTautology) {
                                    branchModel.clearIntervalFilters();
                                } else {
                                    orModel.appendOrBranch(branchModel, node.position);
                                }
                            }
                            default -> {
                                assert outcome == BRANCH_UNCONSTRAINED;
                                rollbackSharedBounds(sharedBoundMark);
                                return BRANCH_UNCONSTRAINED;
                            }
                        }
                    }

                    if (anyTautology) {
                        rollbackSharedBounds(sharedBoundMark);
                        return allExact ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }

                    if (!anyNonEmpty) {
                        rollbackSharedBounds(sharedBoundMark);
                        childModel.intersectEmpty();
                        return allExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }

                    orModel.finishOrUnion();

                    if (orModel.isFullDomainIntervalSet()) {
                        rollbackSharedBounds(sharedBoundMark);
                        orModel.clearIntervalFilters();
                        merged = true;
                        return allExact ? BRANCH_TAUTOLOGY_EXACT : BRANCH_UNCONSTRAINED;
                    }

                    childModel.intersectModel(orModel);
                    merged = true;
                    if (childModel.isEmptyIntervalSet()) {
                        rollbackSharedBounds(sharedBoundMark);
                        childModel.intersectEmpty();
                        return allExact ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
                    }
                    return allExact ? BRANCH_EXACT : BRANCH_SUPERSET;
                } finally {
                    try {
                        branchModel.clear();
                    } finally {
                        try {
                            if (!merged) {
                                rollbackSharedBounds(sharedBoundMark);
                            }
                            orModel.clear();
                        } finally {
                            models.release(branchModel);
                            models.release(orModel);
                            orTreeNodes.setPos(sliceStart);
                        }
                    }
                }
            }

            // Leaf predicate
            final boolean hadIntervalsBefore = childModel.hasIntervalFilters();
            final int prevIntrinsic = node.intrinsicValue;
            final int prevRhsIntrinsic = node.rhs != null ? node.rhs.intrinsicValue : IntrinsicModel.UNDEFINED;
            final boolean extracted;
            try {
                extracted = removeAndIntrinsics(
                        timestampDriver,
                        translator,
                        childModel,
                        node,
                        m,
                        functionParser,
                        metadata,
                        executionContext,
                        true,
                        reader
                );
            } finally {
                node.intrinsicValue = prevIntrinsic;
                if (node.rhs != null) {
                    node.rhs.intrinsicValue = prevRhsIntrinsic;
                }
            }
            if (childModel.isEmptyIntervalSet() || childModel.intrinsicValue == IntrinsicModel.FALSE) {
                childModel.intersectEmpty();
                return extracted ? BRANCH_EMPTY_EXACT : BRANCH_EMPTY_INEXACT;
            }
            if (extracted) {
                return childModel.hasIntervalFilters() ? BRANCH_EXACT : BRANCH_TAUTOLOGY_EXACT;
            }
            return (!hadIntervalsBefore && childModel.hasIntervalFilters()) ? BRANCH_SUPERSET : BRANCH_UNCONSTRAINED;
        } finally {
            isScanFilterCopy = prevIsScanFilterCopy;
        }
    }

    private void flattenSameOperatorChain(ExpressionNode root, boolean isOr) {
        final int stackMark = flattenStack.size();
        flattenStack.add(root);
        try {
            while (flattenStack.size() > stackMark) {
                final int top = flattenStack.size() - 1;
                final ExpressionNode cur = flattenStack.getQuick(top);
                flattenStack.setPos(top);
                if (cur != null
                        && (cur == root || cur.scanFilterCopyKind == ExpressionNode.SCAN_FILTER_COPY_NONE)
                        && (isOr ? isOrOperator(cur) : isAndOperator(cur))) {
                    // Push rhs first so lhs is processed first (left-to-right SQL order).
                    flattenStack.add(cur.rhs);
                    flattenStack.add(cur.lhs);
                    if (flattenStack.size() > MAX_RETAINED_SCRATCH_CAPACITY) {
                        hasOversizedScratch = true;
                    }
                } else {
                    orTreeNodes.add(cur);
                    if (orTreeNodes.size() > MAX_RETAINED_SCRATCH_CAPACITY) {
                        hasOversizedScratch = true;
                    }
                }
            }
        } finally {
            flattenStack.setPos(stackMark);
        }
    }

    /**
     * Reconciles all shared scalar-subquery bound holders created during this {@link #extract0}
     * pass against the final {@code model}. Any holder whose owning publisher was freed or
     * discarded (for example, by a later contradictory timestamp range, empty-set collapse, or
     * full-domain collapse) has its AST link cleared so the retained residual filter compiles the
     * sub-query directly instead of reading an unpublished holder.
     */
    private void reconcileSharedBounds(IntrinsicModel model) {
        final boolean hasLiveModel = model.hasIntervalFilters()
                && !model.isEmptyIntervalSet()
                && model.intrinsicValue != IntrinsicModel.FALSE;
        for (int i = sharedBoundFuncs.size() - 1; i >= 0; i--) {
            final ScalarSubQueryTimestampFunction ssf = sharedBoundFuncs.getQuick(i);
            final ExpressionNode boundNode = sharedBoundNodes.getQuick(i);
            if (!hasLiveModel || !ssf.hasCursorFunction()) {
                ssf.setPublishHolder(null);
                if (boundNode != null) {
                    boundNode.scalarBoundHolder = null;
                }
            }
        }
        sharedBoundFuncs.clear();
        sharedBoundNodes.clear();
    }

    private void rollbackSharedBounds(int mark) {
        for (int i = sharedBoundFuncs.size() - 1; i >= mark; i--) {
            final ScalarSubQueryTimestampFunction ssf = sharedBoundFuncs.getQuick(i);
            final ExpressionNode boundNode = sharedBoundNodes.getQuick(i);
            ssf.setPublishHolder(null);
            if (boundNode != null) {
                boundNode.scalarBoundHolder = null;
            }
            final Function compiled = ssf.releaseCursorFunction();
            if (compiled != null) {
                parkDeclinedScalarBound(compiled, boundNode);
            }
        }
        sharedBoundFuncs.setPos(mark);
        sharedBoundNodes.setPos(mark);
    }

    private int foldInvert(ObjList<MonotonicTimestampFunction> chain, Interval io) {
        int soundness = MonotonicTimestampFunction.EXACT;
        for (int i = 0, n = chain.size(); i < n; i++) {
            final int grade = chain.getQuick(i).invertTimestampInterval(io);
            if (grade == MonotonicTimestampFunction.NONE) {
                return MonotonicTimestampFunction.NONE;
            }
            if (grade == MonotonicTimestampFunction.SUPERSET) {
                soundness = MonotonicTimestampFunction.SUPERSET;
            }
            if (io.getLo() > io.getHi()) {
                return soundness; // empty preimage stays empty through the rest of the chain
            }
        }
        return soundness;
    }

    private int foldInvertProbe(Function head) {
        // Probe the owned head's linked chain with an unbounded interval; head survives the shared
        // tempMonotonicChain being clobbered by a subquery bound compiled while resolving the bounds.
        intervalScratch.of(Long.MIN_VALUE, Long.MAX_VALUE);
        int soundness = MonotonicTimestampFunction.EXACT;
        Function f = head;
        while (f instanceof MonotonicTimestampFunction m) {
            final int grade = m.invertTimestampInterval(intervalScratch);
            if (grade == MonotonicTimestampFunction.NONE) {
                return MonotonicTimestampFunction.NONE;
            }
            if (grade == MonotonicTimestampFunction.SUPERSET) {
                soundness = MonotonicTimestampFunction.SUPERSET;
            }
            if (intervalScratch.getLo() > intervalScratch.getHi()) {
                return soundness;
            }
            f = m.getTimestampArg();
        }
        return soundness;
    }

    private CharSequence getStrFromFunction(
            FunctionParser functionParser,
            ExpressionNode node,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (containsSubQuery(node)) {
            isConstFunction = false;
            return null;
        }
        try (Function func = functionParser.parseFunction(node, metadata, executionContext)) {
            if (!func.isConstant()) {
                isConstFunction = false;
                return null;
            }

            isConstFunction = true;
            final int funcType = func.getType();
            if (
                    funcType == ColumnType.SYMBOL
                            || funcType == ColumnType.STRING
                            || funcType == ColumnType.CHAR
                            || funcType == ColumnType.UNDEFINED
                            || funcType == ColumnType.NULL
                            || funcType == ColumnType.VARCHAR
            ) {
                return Chars.toString(func.getStrA(null));
            } else {
                throw SqlException.$(node.position, "Unexpected function type [").put(ColumnType.nameOf(funcType)).put("]");
            }
        }
    }

    // A column qualifies as the intrinsic key column when key extraction is enabled
    // (isKeyColumnSuppressed is false) and the column is either the preferred key column or, absent
    // a preferred one, an indexed column. isKeyColumnSuppressed is set when the caller has no factory
    // that can consume a key intrinsic - a multi-column or non-symbol LATEST ON - so the
    // predicate stays a residual filter instead of being silently dropped.
    private boolean isColumnPreferredOrIndexedAndKeyColumnAllowed(
            CharSequence columnName,
            RecordMetadata m,
            boolean isKeyColumnSuppressed
    ) {
        return !isTimestampOnly && !isKeyColumnSuppressed &&
                (
                        Chars.equalsIgnoreCaseNc(columnName, preferredKeyColumn)
                                || (preferredKeyColumn == null && !noIndex && useIndexedSymbolFilters && m.isColumnIndexed(m.getColumnIndex(columnName)))
                );
    }

    private boolean isCorrectType(int type) {
        return type != ExpressionNode.OPERATION;
    }

    private boolean isGeoHashConstFunction(Function fn) {
        return (fn instanceof AbstractGeoHashFunction) && fn.isConstant();
    }

    private boolean isIdentityTimestampOperand(
            ExpressionNode operand,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) {
        final Function head = compileMonotonicChain(operand, functionParser, metadata, executionContext);
        if (head == null) {
            return false;
        }
        final boolean isIdentity = tempMonotonicChain.size() == 0;
        Misc.free(head);
        return isIdentity;
    }

    private boolean isNull(ExpressionNode node) {
        return node == null || isNullKeyword(node.token);
    }

    private boolean isTimestamp(ExpressionNode n) {
        return Chars.equalsIgnoreCaseNc(n.token, timestamp);
    }

    // calculates intersect of existing and new set for IN ()
    // and sum of existing and new set for NOT IN ()
    // returns false when there's a type clash between items with the same 'key', e.g. ':id' literal and :id bind variable
    private boolean mergeKeys(IntrinsicModel model, boolean includedValues) {
        CharSequenceHashSet values;
        IntList positions;
        IntList types;
        if (includedValues) {
            values = tempKeyValues;
            positions = tempKeyValuePos;
            types = tempKeyValueType;
        } else {
            values = tempKeyExcludedValues;
            positions = tempKeyExcludedValuePos;
            types = tempKeyExcludedValueType;
        }
        tempK.clear();
        tempP.clear();
        tempT.clear();

        if (includedValues) { // intersect
            for (int i = 0, k = tempKeys.size(); i < k; i++) {
                if (values.contains(tempKeys.get(i)) && tempK.add(tempKeys.get(i))) {
                    tempP.add(tempPos.get(i));
                    tempT.add(tempType.get(i));
                }
            }
        } else { // sum
            tempK.addAll(values);
            tempP.addAll(positions);
            tempT.addAll(types);

            for (int i = 0, k = tempKeys.size(); i < k; i++) {
                if (tempK.add(tempKeys.get(i))) {
                    tempP.add(tempPos.get(i));
                    tempT.add(tempType.get(i));
                } else if (tempKeys.get(i) != null) {
                    int listIdx = tempK.getListIndexOf(tempKeys.get(i));
                    if (isTypeMismatch(tempType.get(i), tempT.get(listIdx))) {
                        return false;
                    }
                }
            }
        }

        values.clear();
        positions.clear();
        types.clear();

        if (tempK.size() > 0) {
            values.addAll(tempK);
            positions.addAll(tempP);
            types.addAll(tempT);
        } else {
            model.intrinsicValue = IntrinsicModel.FALSE;
        }

        return true;
    }

    private long parseFullOrPartialDate(
            TimestampDriver timestampDriver,
            boolean equalsTo,
            ExpressionNode node,
            boolean isLo
    ) throws NumericException {
        long ts;
        if (Chars.isQuoted(node.token)) {
            try {
                // Timestamp string
                ts = timestampDriver.parseQuotedLiteral(node.token);
            } catch (NumericException e) {
                // Timestamp format
                ts = timestampDriver.parseAnyFormat(node.token, 1, node.token.length() - 1);
            }
        } else {
            // Timestamp epoch (long)
            ts = Numbers.parseLong(node.token);
        }
        if (!equalsTo) {
            ts += isLo ? 1 : -1;
        }
        return ts;
    }

    private @Nullable Function parseTimestampBoundFunction(
            FunctionParser functionParser,
            ExpressionNode boundNode,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (containsSubQuery(boundNode)) {
            return null;
        }
        return isScanFilterCopy
                ? functionParser.parseFunctionTrackNonThrowing(boundNode, metadata, executionContext)
                : functionParser.parseFunction(boundNode, metadata, executionContext);
    }

    /**
     * Compiles a scalar sub-query bound without consuming its query model. The compile is
     * speculative: every path that declines pruning keeps the predicate as a residual row filter,
     * which re-compiles this very node (and re-compiles it once more per worker for a parallel
     * filter). {@link SqlCodeGenerator#generate} consumes a model's WHERE, LATEST ON, and LIMIT
     * markers, so without this snapshot/restore the second generation would silently drop the
     * sub-query's filters, LATEST ON, or LIMIT and compare against the wrong bound.
     */
    private Function parseScalarSubQueryBound(
            ExpressionNode boundNode,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        // Local snapshot rather than scratch fields: compiling the sub-query re-enters extract() on
        // this parser, and a nested bound would clobber shared scratch mid-call.
        final QueryModelGenerationState.Snapshot snapshot = QueryModelGenerationState.Snapshot.captureModel(boundNode.queryModel);
        try {
            return functionParser.parseFunction(boundNode, metadata, executionContext);
        } finally {
            if (snapshot != null) {
                snapshot.restore(exprNodePool);
            }
        }
    }

    /**
     * Hands a declined scalar sub-query bound to the residual filter that is about to compile the
     * same sub-query node, instead of freeing a factory only to generate an identical one. Anything
     * that is not a scalar sub-query bound, or has no QUERY node to key on, is freed as before.
     * <p>
     * The slot is owned by this parser and released by {@link #freeScalarBoundCompileCaches()} when
     * the enclosing generation finishes, so a bound that is never consumed - a predicate optimized
     * away, or a generation that threw - cannot leak an open factory.
     */
    private void parkDeclinedScalarBound(Function bound, ExpressionNode boundNode) {
        if (bound == null) {
            return;
        }
        Function compiled = bound;
        if (bound instanceof ScalarSubQueryTimestampFunction ssf) {
            // Park the wrapped sub-query, not the timestamp-bound wrapper: the residual expects the
            // same cursor function a fresh generation would produce.
            compiled = ssf.releaseCursorFunction();
            Misc.free(ssf);
        }
        if (compiled == null) {
            return;
        }
        if (boundNode == null || boundNode.type != ExpressionNode.QUERY) {
            Misc.free(compiled);
            return;
        }
        ScalarSubQueryCompileCache cache = boundNode.scalarBoundCompileCache;
        if (cache == null) {
            cache = new ScalarSubQueryCompileCache();
            boundNode.scalarBoundCompileCache = cache;
            scalarBoundCompileCaches.add(cache);
        }
        cache.put(compiled);
    }

    private void processArgument(
            ExpressionNode inArg,
            RecordMetadata metadata,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            int columnType,
            LongList prefixes
    ) throws SqlException {
        final int position = inArg.position;

        if (isNull(inArg)) {
            throw SqlException.$(position, "GeoHash value expected");
        }

        final int type;
        final long hash;

        if (isFunc(inArg)) {
            try (Function func = functionParser.parseFunction(inArg, metadata, executionContext)) {
                if (isGeoHashConstFunction(func)) {
                    type = func.getType();
                    hash = GeoHashes.getGeoLong(type, func, null);
                } else {
                    throw SqlException.$(inArg.position, "GeoHash const function expected");
                }
            }
        } else {
            final boolean isConstant = inArg.type == ExpressionNode.CONSTANT;
            final CharSequence token = inArg.token;
            final int len = token.length();

            final boolean isBitsPrefix = len > 2 && token.charAt(0) == '#' && token.charAt(1) == '#';
            final boolean isCharsPrefix = len > 1 && token.charAt(0) == '#';

            if (!(isConstant && (isBitsPrefix || isCharsPrefix))) {
                throw SqlException.$(position, "GeoHash literal expected");
            }

            try {
                if (!isBitsPrefix) {
                    final int sdd = ExpressionParser.extractGeoHashSuffix(position, token);
                    final int sddLen = Numbers.decodeLowShort(sdd);
                    final int bits = Numbers.decodeHighShort(sdd);
                    type = ColumnType.getGeoHashTypeWithBits(bits);
                    hash = GeoHashes.fromStringTruncatingNl(token, 1, len - sddLen, bits);
                } else {
                    int bits = len - 2;
                    if (bits <= ColumnType.GEOLONG_MAX_BITS) {
                        type = ColumnType.getGeoHashTypeWithBits(bits);
                        hash = GeoHashes.fromBitStringNl(token, 2);
                    } else {
                        throw SqlException.$(position, "GeoHash bits literal expected");
                    }
                }
            } catch (NumericException ignored) {
                throw SqlException.$(position, "GeoHash literal expected");
            }
        }
        try {
            GeoHashes.addNormalizedGeoPrefix(hash, type, columnType, prefixes);
        } catch (NumericException e) {
            throw SqlException.$(position, "GeoHash prefix precision mismatch");
        }
    }

    /**
     * Rewrites an and_offset pseudo-function node in place into an equivalent, compilable residual
     * predicate when its timestamp offset cannot be pushed down as an interval scan. The wrapped inner
     * predicate references the source timestamp column (SqlOptimiser rewrote the virtual alias to the
     * source column before wrapping), so each such literal is wrapped back in
     * {@code dateadd(unit, stride, source_ts)} to restore the original {@code tt <op> bound} semantics.
     * Without this, the internal and_offset node would reach the function compiler and fail with
     * "unknown function name: and_offset".
     *
     * @param node      the and_offset function node to rewrite in place
     * @param predicate the wrapped inner predicate (and_offset arg 2)
     * @param unitToken the dateadd period token, e.g. {@code 'h'} (and_offset arg 1)
     * @param stride    the dateadd stride, i.e. the negated stored (inverse) offset
     */
    private void rebuildAndOffsetResidual(ExpressionNode node, ExpressionNode predicate, CharSequence unitToken, int stride) {
        // Rewrite any nested wrapper first. moveWhereInsideSubQueries wraps once per annotated model
        // as it pushes the predicate down, so the LAST wrap applied - the innermost model's - ends up
        // as the OUTERMOST and_offset node. This method therefore sees the innermost model's unit,
        // and the wrapper it holds carries an outer model's unit that must land further from the
        // source timestamp. wrapTimestampLiteral only replaces LITERAL nodes, so whichever pass runs
        // first plants its dateadd at the leaf and the later pass nests around it. Recursing here
        // rewrites the inner wrapper while the leaf is still a bare literal, giving
        // dateadd(outer_unit, o2, dateadd(this_unit, o1, ts)); wrapping first would instead yield
        // dateadd(this_unit, o1, dateadd(outer_unit, o2, ts)), and calendar units do not commute with
        // fixed-tick units. It also removes the nested wrapper at source, so no and_offset survives
        // into the residual filter. Mirrors rebuildStrandedAndOffsets, which recurses for this reason.
        rebuildStrandedAndOffsets(expressionNodePool, predicate, timestamp);
        // The temp interval extraction may have marked predicate sub-nodes as consumed (intrinsicValue
        // TRUE); reset them so collapseIntrinsicNodes keeps the whole reconstructed residual. This runs
        // after the recursion above so a TRUE mark the inner wrapper's copyFrom carried up is cleared too.
        resetIntrinsicMarks(predicate);
        // The stride is invariant across the subtree, so format it once here rather than once
        // per wrapped literal down in the recursion.
        wrapTimestampLiterals(expressionNodePool, predicate, unitToken, Integer.toString(stride), timestamp);
        copyFromPreservingScanFilterCopy(node, predicate);
    }

    /**
     * Rewrites every {@code and_offset} pseudo-function node still present in {@code node} into an
     * equivalent, compilable {@code dateadd(unit, stride, source_ts) <op> bound} residual.
     * <p>
     * {@link #analyzeAndOffset} already does this for the wrappers it sees, but it only runs when a
     * model goes through interval extraction. {@code SqlOptimiser#moveWhereInsideSubQueries} pushes a
     * wrapper onto whatever nested model it finds, and a model that never reaches interval extraction
     * (for instance a sub-query carrying a LIMIT) hands the wrapper straight to the function compiler,
     * which fails with "unknown function name: and_offset" and leaks an internal name to the user.
     * <p>
     * No single layer compiles every filter, so two callers outside interval extraction run this:
     * {@code SqlCodeGenerator#generateFilter0} calls it on every WHERE clause it compiles, and
     * {@code SqlOptimiser#rebuildStrandedAndOffsets} calls it with a null designated timestamp on
     * post-join filters, which the join code compiles without {@code generateFilter0}.
     * <p>
     * This method rebuilds a wrapper that SqlOptimiser inserted ({@link ExpressionNode#isOptimiserAndOffset})
     * over the column its predicate names, designated timestamp or not: the optimiser wraps a predicate
     * only when every column literal in it names the {@code dateadd()} column
     * ({@code SqlOptimiser#referencesOnlyTimestampAlias}), and renames that literal at each pushdown hop,
     * so the residual is the query's own predicate. It rebuilds a hand-written call only over
     * {@code designatedTimestamp}.
     * <p>
     * The rewrite is idempotent: {@code copyFrom} replaces the wrapper with the rebuilt predicate, so a
     * second pass finds no {@code and_offset} node.
     */
    public static void rebuildStrandedAndOffsets(ObjectPool<ExpressionNode> pool, ExpressionNode node, @Nullable CharSequence designatedTimestamp) {
        rebuildStrandedAndOffsets0(pool, node, designatedTimestamp, 0);
    }

    private static void rebuildStrandedAndOffsets0(
            ObjectPool<ExpressionNode> pool,
            ExpressionNode node,
            @Nullable CharSequence designatedTimestamp,
            int depth
    ) {
        if (node == null) {
            return;
        }
        if (depth >= REBUILD_AND_OFFSET_ITERATIVE_DEPTH) {
            rebuildStrandedAndOffsetsIterative(pool, node, designatedTimestamp);
            return;
        }
        if (tryRebuildAndOffsetNode(pool, node, designatedTimestamp)) {
            return;
        }
        rebuildStrandedAndOffsets0(pool, node.lhs, designatedTimestamp, depth + 1);
        rebuildStrandedAndOffsets0(pool, node.rhs, designatedTimestamp, depth + 1);
        for (int i = 0, n = node.args.size(); i < n; i++) {
            rebuildStrandedAndOffsets0(pool, node.args.getQuick(i), designatedTimestamp, depth + 1);
        }
    }

    private static void rebuildStrandedAndOffsetsIterative(
            ObjectPool<ExpressionNode> pool,
            ExpressionNode root,
            @Nullable CharSequence designatedTimestamp
    ) {
        ObjList<ExpressionNode> work = null;
        ExpressionNode cur = root;
        while (cur != null) {
            if (!tryRebuildAndOffsetNode(pool, cur, designatedTimestamp)) {
                ExpressionNode next = null;
                final ObjList<ExpressionNode> args = cur.args;
                for (int i = args.size() - 1; i >= 0; i--) {
                    final ExpressionNode arg = args.getQuick(i);
                    if (arg != null && (arg.lhs != null || arg.rhs != null || arg.args.size() > 0)) {
                        if (next != null) {
                            if (work == null) {
                                work = new ObjList<>();
                            }
                            work.add(next);
                        }
                        next = arg;
                    }
                }
                final ExpressionNode rhs = cur.rhs;
                if (rhs != null && (rhs.lhs != null || rhs.rhs != null || rhs.args.size() > 0)) {
                    if (next != null) {
                        if (work == null) {
                            work = new ObjList<>();
                        }
                        work.add(next);
                    }
                    next = rhs;
                }
                final ExpressionNode lhs = cur.lhs;
                if (lhs != null && (lhs.lhs != null || lhs.rhs != null || lhs.args.size() > 0)) {
                    if (next != null) {
                        if (work == null) {
                            work = new ObjList<>();
                        }
                        work.add(next);
                    }
                    next = lhs;
                }
                if (next != null) {
                    cur = next;
                    continue;
                }
            }
            if (work != null && work.size() > 0) {
                final int last = work.size() - 1;
                cur = work.getQuick(last);
                work.setQuick(last, null);
                work.setPos(last);
            } else {
                cur = null;
            }
        }
    }

    private static boolean tryRebuildAndOffsetNode(
            ObjectPool<ExpressionNode> pool,
            ExpressionNode node,
            @Nullable CharSequence designatedTimestamp
    ) {
        if (node.type == ExpressionNode.FUNCTION
                && Chars.equalsIgnoreCase(node.token, "and_offset")
                && node.args.size() == 3) {
            // and_offset args are stored in reverse order: [offset, unit, predicate]
            final ExpressionNode predicate = node.args.getQuick(2);
            final ExpressionNode unitNode = node.args.getQuick(1);
            final ExpressionNode offsetNode = node.args.getQuick(0);
            // Rewrite an optimiser wrapper over the column its predicate names: the optimiser wraps only a
            // predicate over the dateadd() column, so the check below just confirms that it names a column.
            // Rewrite a hand-written wrapper only when its inner predicate references the designated
            // timestamp, mirroring the analyzeAndOffset guard. A hand-written and_offset over any other
            // column would otherwise be rewritten into dateadd(...) over that column, silently treating
            // a non-timestamp value as a timestamp and dropping rows; leave it for the function compiler,
            // which rejects it as an unknown function name.
            final CharSequence column = node.isOptimiserAndOffset ? findLiteralToken(predicate) : designatedTimestamp;
            if (referencesColumn(predicate, column)
                    && unitNode.type == ExpressionNode.CONSTANT
                    && unitNode.token != null
                    && !unitNode.token.isEmpty()
                    && offsetNode.type == ExpressionNode.CONSTANT) {
                try {
                    // The stored offset is the inverse of the original dateadd stride, so negate it
                    // to restore the virtual-column semantics - see analyzeAndOffset.
                    final int stride = -Numbers.parseInt(offsetNode.token);
                    rebuildStrandedAndOffsets(pool, predicate, designatedTimestamp);
                    resetIntrinsicMarks(predicate);
                    wrapTimestampLiterals(pool, predicate, unitNode.token, Integer.toString(stride), column);
                    copyFromPreservingScanFilterCopy(node, predicate);
                    return true;
                } catch (NumericException ignore) {
                    // Not a well-formed wrapper; leave it for the function compiler to reject.
                }
            }
        }
        return false;
    }

    /**
     * Recursively reports whether any column literal in {@code node} names {@code columnName}
     * (case-insensitive, null-safe: a null {@code columnName} never matches).
     * <p>
     * {@link #rebuildStrandedAndOffsets} calls it to gate the stranded and_offset rewrite, and the
     * column it passes depends on the wrapper. For a hand-written wrapper it passes the designated
     * timestamp, so the check confirms that the wrapped predicate references that column; with a null
     * designated timestamp, as SqlOptimiser passes for post-join filters, the check always fails. For
     * an optimiser wrapper it passes the predicate's own first column literal, so the check only
     * confirms that the predicate names a column.
     */
    private static boolean referencesColumn(ExpressionNode node, CharSequence columnName) {
        if (node == null || columnName == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return Chars.equalsIgnoreCaseNc(node.token, columnName);
        }
        if (referencesColumn(node.lhs, columnName) || referencesColumn(node.rhs, columnName)) {
            return true;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (referencesColumn(node.args.getQuick(i), columnName)) {
                return true;
            }
        }
        return false;
    }

    private static void clearBoundedIntList(IntList list) {
        if (list.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            list.restoreInitialCapacity();
        } else {
            list.clear();
        }
    }

    private static void clearBoundedLongList(LongList list) {
        if (list.capacity() > MAX_RETAINED_SCRATCH_CAPACITY) {
            list.restoreInitialCapacity();
        } else {
            list.clear();
        }
    }

    private void clearNodeSearchStack() {
        nodeSearchStack.clear();
        if (nodeSearchStack.getCapacity() > NODE_SEARCH_STACK_SHRINK_THRESHOLD) {
            nodeSearchStack.resetCapacity();
        }
        if (nodeSearchState.capacity() > NODE_SEARCH_STACK_SHRINK_THRESHOLD) {
            nodeSearchState.restoreInitialCapacity();
        } else {
            nodeSearchState.clear();
        }
    }

    private boolean referencesTimestamp(ExpressionNode node) {
        if (node == null || timestamp == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return isTimestamp(node);
        }
        ExpressionNode cur = node;
        try {
            while (cur != null) {
                if (cur.type == ExpressionNode.LITERAL) {
                    if (isTimestamp(cur)) {
                        return true;
                    }
                    cur = nodeSearchStack.pop();
                    continue;
                }
                ExpressionNode next = null;
                final ObjList<ExpressionNode> args = cur.args;
                final int argCount = args.size();
                if (argCount > 0) {
                    for (int i = argCount - 1; i >= 0; i--) {
                        final ExpressionNode arg = args.getQuick(i);
                        if (arg == null) {
                            continue;
                        }
                        if (arg.type == ExpressionNode.LITERAL) {
                            if (isTimestamp(arg)) {
                                return true;
                            }
                        } else if (arg.lhs != null || arg.rhs != null || arg.args.size() > 0) {
                            if (next != null) {
                                nodeSearchStack.push(next);
                            }
                            next = arg;
                        }
                    }
                }
                final ExpressionNode rhs = cur.rhs;
                if (rhs != null) {
                    if (rhs.type == ExpressionNode.LITERAL) {
                        if (isTimestamp(rhs)) {
                            return true;
                        }
                    } else if (rhs.lhs != null || rhs.rhs != null || rhs.args.size() > 0) {
                        if (next != null) {
                            nodeSearchStack.push(next);
                        }
                        next = rhs;
                    }
                }
                final ExpressionNode lhs = cur.lhs;
                if (lhs != null) {
                    if (lhs.type == ExpressionNode.LITERAL) {
                        if (isTimestamp(lhs)) {
                            return true;
                        }
                    } else if (lhs.lhs != null || lhs.rhs != null || lhs.args.size() > 0) {
                        if (next != null) {
                            nodeSearchStack.push(next);
                        }
                        next = lhs;
                    }
                }
                cur = next != null ? next : nodeSearchStack.pop();
            }
            return false;
        } finally {
            clearNodeSearchStack();
        }
    }

    private boolean removeAndIntrinsics(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            boolean isKeyColumnSuppressed,
            TableReader reader
    ) throws SqlException {
        if (node.token == null || node.type == ExpressionNode.LITERAL) {
            // tokenless node, e.g. a sub-query used directly as a boolean predicate, or a BOOLEAN column,
            // whose name may spell an operator, such as "between" or "in"; not an intrinsic, keep it as a
            // regular filter
            return false;
        }
        final boolean prevIsScanFilterCopy = isScanFilterCopy;
        if (node.scanFilterCopyKind != ExpressionNode.SCAN_FILTER_COPY_NONE) {
            isScanFilterCopy = true;
        }
        try {
            return switch (intrinsicOps.get(node.token)) {
                case INTRINSIC_OP_IN ->
                        analyzeIn(timestampDriver, translator, model, node, m, functionParser, executionContext, isKeyColumnSuppressed, reader);
                case INTRINSIC_OP_GREATER_EQ ->
                        analyzeGreater(timestampDriver, model, node, true, functionParser, metadata, executionContext);
                case INTRINSIC_OP_GREATER ->
                        analyzeGreater(timestampDriver, model, node, false, functionParser, metadata, executionContext);
                case INTRINSIC_OP_LESS_EQ ->
                        analyzeLess(timestampDriver, model, node, true, functionParser, metadata, executionContext);
                case INTRINSIC_OP_LESS ->
                        analyzeLess(timestampDriver, model, node, false, functionParser, metadata, executionContext);
                case INTRINSIC_OP_EQUAL ->
                        analyzeEquals(timestampDriver, translator, model, node, m, functionParser, executionContext, isKeyColumnSuppressed, reader);
                case INTRINSIC_OP_NOT_EQ ->
                        analyzeNotEquals(timestampDriver, translator, model, node, m, functionParser, executionContext, isKeyColumnSuppressed, reader);
                case INTRINSIC_OP_NOT ->
                        node.rhs != null && node.rhs.token != null && node.rhs.type != ExpressionNode.LITERAL && ((
                                isInKeyword(node.rhs.token) && analyzeNotIn(
                                        timestampDriver,
                                        translator,
                                        model,
                                        node,
                                        m,
                                        functionParser,
                                        metadata,
                                        executionContext,
                                        isKeyColumnSuppressed,
                                        reader
                                ))
                                || (
                                isBetweenKeyword(node.rhs.token) && analyzeNotBetween(
                                        timestampDriver,
                                        translator,
                                        model,
                                        node,
                                        m,
                                        functionParser,
                                        metadata,
                                        executionContext
                                )
                        ));
                case INTRINSIC_OP_BETWEEN ->
                        analyzeBetween(timestampDriver, translator, model, node, m, functionParser, metadata, executionContext);
                case INTRINSIC_OP_AND_OFFSET ->
                        analyzeAndOffset(timestampDriver, translator, model, node, m, functionParser, metadata, executionContext, isKeyColumnSuppressed, reader);
                default -> false;
            };
        } finally {
            isScanFilterCopy = prevIsScanFilterCopy;
        }
    }

    private void removeNodes(ExpressionNode b, ObjList<ExpressionNode> nodes) {
        tempNodes.clear();
        for (int i = 0, size = nodes.size(); i < size; i++) {
            ExpressionNode node = nodes.get(i);
            if ((node.lhs != null && Chars.equals(node.lhs.token, b.token))
                    || (node.rhs != null && Chars.equals(node.rhs.token, b.token))) {
                node.intrinsicValue = IntrinsicModel.TRUE;
                tempNodes.add(node);
            }
        }
        for (int i = 0, size = tempNodes.size(); i < size; i++) {
            nodes.remove(tempNodes.get(i));
        }
    }

    private boolean removeWithin(
            AliasTranslator translator,
            ExpressionNode node,
            RecordMetadata metadata,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            LongList prefixes) throws SqlException {

        if (node.type != ExpressionNode.LITERAL && isWithinKeyword(node.token)) {

            if (prefixes.size() > 0) {
                throw SqlException.$(node.position, "Multiple 'within' expressions not supported");
            }

            if (node.paramCount < 2) {
                throw SqlException.$(node.position, "Too few arguments for 'within'");
            }

            ExpressionNode col = node.paramCount < 3 ? node.lhs : node.args.getLast();

            if (col.type != ExpressionNode.LITERAL) {
                throw SqlException.unexpectedToken(col.position, col.token);
            }

            CharSequence column = translator.translateAlias(col.token);

            if (metadata.getColumnIndexQuiet(column) == -1) {
                throw SqlException.invalidColumn(col.position, col.token);
            }

            final int hashColumnIndex = metadata.getColumnIndex(column);
            final int hashColumnType = metadata.getColumnType(hashColumnIndex);

            if (!ColumnType.isGeoHash(hashColumnType)) {
                throw SqlException.$(node.position, "GeoHash column type expected");
            }

            if (prefixes.size() == 0) {
                prefixes.add(hashColumnIndex);
                prefixes.add(hashColumnType);
            }

            int c = node.paramCount - 1;

            if (c == 1) {
                ExpressionNode inArg = node.rhs;
                processArgument(inArg, metadata, functionParser, executionContext, hashColumnType, prefixes);
            } else {
                for (c--; c > -1; c--) {
                    ExpressionNode inArg = node.args.getQuick(c);
                    processArgument(inArg, metadata, functionParser, executionContext, hashColumnType, prefixes);
                }
            }
            node.intrinsicValue = IntrinsicModel.TRUE;
            return true;
        } else {
            return false;
        }
    }

    private void resetExcludedNodes() {
        revertNodes(keyExclNodes);
    }

    private static void resetIntrinsicMarks(ExpressionNode node) {
        if (node == null) {
            return;
        }
        node.intrinsicValue = IntrinsicModel.UNDEFINED;
        resetIntrinsicMarks(node.lhs);
        resetIntrinsicMarks(node.rhs);
        final ObjList<ExpressionNode> args = node.args;
        for (int i = 0, n = args.size(); i < n; i++) {
            resetIntrinsicMarks(args.getQuick(i));
        }
    }

    private void resetNodes() {
        revertNodes(keyNodes);
        resetExcludedNodes();
    }

    /**
     * Resolves one scalar bound of a monotonic-timestamp predicate into either a compile-time
     * constant (written to {@link #resolvedBoundConst}) or a deferred runtime function (written to
     * {@link #resolvedBoundFunc}, ownership passing to the caller). The returned status selects the
     * outcome; see the {@code BOUND_*} constants.
     */
    // Links a scalar sub-query pruning bound to its retained residual filter so both read one frozen
    // value. The bound (owner) publishes into the holder at scan open; the residual - re-compiled from
    // the same sub-query node, including per-worker clones - reads that holder via
    // ScalarSubQueryBoundRefFunction instead of opening the sub-query again.
    private void shareScalarSubQueryBound(Function bound, ExpressionNode boundNode) {
        // Only actual scalar SUBQUERY bounds need sharing; direct runtime constants (bind variables,
        // now()) already re-read the same frozen SqlExecutionContext snapshot on every open.
        if (boundNode != null && bound instanceof ScalarSubQueryTimestampFunction ssf) {
            final ScalarTimestampBoundHolder holder = new ScalarTimestampBoundHolder(ssf.getType());
            ssf.setPublishHolder(holder);
            boundNode.scalarBoundHolder = holder;
            sharedBoundFuncs.add(ssf);
            sharedBoundNodes.add(boundNode);
        }
    }

    private int resolveScalarBound(
            int outType,
            TimestampDriver outDriver,
            ExpressionNode boundNode,
            boolean equalsTo,
            boolean isLo,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final boolean isTimestamp = ColumnType.isTimestamp(outType);
        resolvedBoundFunc = null;
        if (boundNode.type == ExpressionNode.CONSTANT) {
            if (isNullKeyword(boundNode.token)) {
                return isTimestampOnly ? BOUND_EMPTY : BOUND_FALSE;
            }
            if (isTimestamp) {
                if (isTimestampOnly && isUnquotedNonLongConstant(boundNode)) {
                    return BOUND_FAIL;
                }
                final long b;
                try {
                    b = parseFullOrPartialDate(outDriver, true, boundNode, isLo);
                } catch (NumericException e) {
                    throw SqlException.invalidDate(boundNode.token, boundNode.position);
                }
                final short adj = adjustComparison(equalsTo, isLo);
                // a strict bound just past the type extreme (`x > MAX`, `x < MIN`) matches nothing
                if ((adj > 0 && b == Long.MAX_VALUE) || (adj < 0 && b == Long.MIN_VALUE)) {
                    return BOUND_EMPTY;
                }
                resolvedBoundConst = b + adj;
            } else {
                final long b;
                try {
                    b = Numbers.parseLong(boundNode.token);
                } catch (NumericException e) {
                    return BOUND_FAIL;
                }
                final short adj = adjustComparison(equalsTo, isLo);
                // a strict bound just past the type extreme (`x > MAX`, `x < MIN`) matches nothing
                if ((adj > 0 && b == Long.MAX_VALUE) || (adj < 0 && b == Long.MIN_VALUE)) {
                    return BOUND_EMPTY;
                }
                resolvedBoundConst = b + adj;
            }
            return BOUND_CONST;
        }
        if (boundNode.type == ExpressionNode.QUERY) {
            // scalar subquery bound, e.g. dateadd('h',1,ts) >= (select ...). Only a
            // single-timestamp-column cursor qualifies; it is evaluated at scan open,
            // exactly like a runtime-constant (bind variable) bound.
            if (!isTimestamp || isScanFilterCopy) {
                return BOUND_FAIL;
            }
            // Stop speculating once the bound nesting gets pathological: the compile below is
            // discarded on every decline and re-done by the residual, so each extra level doubles
            // compile time. Declining here costs only the pruning optimization.
            if (scalarBoundDepth >= MAX_SPECULATIVE_SCALAR_BOUND_DEPTH) {
                return BOUND_FAIL;
            }
            scalarBoundSpeculated = true;
            Function owner = parseScalarSubQueryBound(boundNode, functionParser, metadata, executionContext);
            try {
                if (checkCursorFunctionReturnsSingleTimestamp(owner)) {
                    owner = new ScalarSubQueryTimestampFunction(owner, boundNode.position);
                    resolvedBoundFunc = owner;
                    owner = null;
                    return BOUND_FUNC;
                }
                return BOUND_FAIL;
            } finally {
                // owner is still the raw sub-query cursor function here - it is nulled once wrapped
                // and adopted - so it is exactly what the residual would otherwise re-generate.
                parkDeclinedScalarBound(owner, boundNode);
            }
        }
        if (isFunc(boundNode)) {
            if (referencesTimestamp(boundNode)) {
                return BOUND_FAIL;
            }
            final Function bound = parseTimestampBoundFunction(functionParser, boundNode, metadata, executionContext);
            if (bound == null) {
                return BOUND_FAIL;
            }
            boolean isRetained = false;
            try {
                if (isTimestamp) {
                    if (!checkTimestampBoundFunction(metadata, executionContext, bound, boundNode.position)) {
                        return BOUND_FAIL;
                    }
                } else if (!isIntegerType(bound.getType())) {
                    return BOUND_FAIL;
                }
                if (bound.isConstant()) {
                    // int and long bounds both read as long: IntFunction.getLong() widens
                    // and maps INT_NULL to LONG_NULL.
                    final long b = isTimestamp
                            ? getTimestampFromConstFunction(outDriver, bound, boundNode.position, false)
                            : bound.getLong(null);
                    if (b == Numbers.LONG_NULL) {
                        return BOUND_EMPTY;
                    }
                    final short adj = adjustComparison(equalsTo, isLo);
                    if (adj > 0 && b == Long.MAX_VALUE) {
                        return BOUND_EMPTY;
                    }
                    resolvedBoundConst = b + adj;
                    return BOUND_CONST;
                }
                if (bound.isRuntimeConstant()
                        && (!isScanFilterCopy
                        || (isTimestamp
                        ? isNonThrowingMonotonicTimestampBound(outDriver, bound, functionParser.isLastFunctionNonThrowing())
                        : functionParser.isLastFunctionNonThrowing()))) {
                    resolvedBoundFunc = bound;
                    isRetained = true;
                    return BOUND_FUNC;
                }
                return BOUND_FAIL;
            } finally {
                if (!isRetained) {
                    Misc.free(bound);
                }
            }
        }
        return BOUND_FAIL;
    }

    private boolean translateBetweenToTimestampModel(
            TimestampDriver timestampDriver,
            IntrinsicModel model,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            ExpressionNode node
    ) throws SqlException {
        if (node.type == ExpressionNode.CONSTANT) {
            if (isTimestampOnly && isUnquotedNonLongConstant(node)) {
                return false;
            }
            model.setBetweenBoundary(parseTokenAsTimestamp(timestampDriver, node));
            return true;
        } else if (!isScanFilterCopy && node.type == ExpressionNode.QUERY) {
            // scalar subquery bound, e.g. ts BETWEEN (select ...) AND (select ...). Only a
            // single-timestamp-column cursor qualifies; it is evaluated at scan open, exactly
            // like a runtime-constant (bind variable) bound.
            //
            // Same speculation budget as the monotonic channel: this compile is discarded whenever
            // the BETWEEN translation is abandoned - notably when the OTHER boundary turns out not
            // to be translatable - and the predicate then stays a residual filter that generates
            // this very sub-query again. Uncharged, that doubles compile time per nesting level.
            if (scalarBoundDepth >= MAX_SPECULATIVE_SCALAR_BOUND_DEPTH) {
                // decline: the caller keeps the predicate as a residual filter, which is always
                // sound - it only forgoes the interval-pruning optimization.
                return false;
            }
            scalarBoundSpeculated = true;
            final Function func = parseScalarSubQueryBound(node, functionParser, metadata, executionContext);
            boolean isRetained = false;
            Throwable failure = null;
            try {
                if (checkCursorFunctionReturnsSingleTimestamp(func)) {
                    final Function boundFunc = isTimestampOnly
                            ? new ScalarSubQueryTimestampFunction(func, node.position)
                            : func;
                    try {
                        model.setBetweenBoundary(boundFunc, node.position);
                        if (isTimestampOnly) {
                            lastBetweenSharedFunc = (ScalarSubQueryTimestampFunction) boundFunc;
                        }
                        isRetained = true;
                        return true;
                    } catch (Throwable th) {
                        // A pre-adoption failure leaves boundFunc caller-owned. A terminal handoff
                        // marks it consumed before invoking throwing cleanup, so this catch must
                        // not close it again.
                        isRetained = model.isBetweenBoundaryFunctionConsumed();
                        if (!isRetained && boundFunc != func) {
                            ((ScalarSubQueryTimestampFunction) boundFunc).releaseCursorFunction();
                            Misc.freeBestEffort(th, boundFunc);
                        }
                        throw th;
                    }
                }
            } catch (Throwable th) {
                failure = th;
                throw th;
            } finally {
                if (!isRetained) {
                    if (failure == null) {
                        // Graceful decline: the predicate stays a residual filter that would
                        // otherwise generate this same sub-query, so hand the compile over. Parking
                        // only stores a reference, so unlike the free below it cannot throw.
                        parkDeclinedScalarBound(func, node);
                    } else {
                        Misc.freeBestEffort(failure, func);
                    }
                }
            }
            return false;
        } else if (isFunc(node)) {
            final Function func = parseTimestampBoundFunction(functionParser, node, metadata, executionContext);
            if (func == null) {
                return false;
            }
            boolean isRetained = false;
            Throwable failure = null;
            try {
                if (!checkTimestampBoundFunction(metadata, executionContext, func, node.position)) {
                    return false;
                }
                if (func.isConstant()) {
                    final long timestamp = getTimestampFromConstFunction(timestampDriver, func, node.position, false);
                    model.setBetweenBoundary(timestamp);
                    return true;
                } else if (func.isRuntimeConstant()
                        && (!isScanFilterCopy || isNonThrowingRuntimeTimestampBound(timestampDriver, func, functionParser.isLastFunctionNonThrowing()))) {
                    try {
                        model.setBetweenBoundary(func, node.position);
                        isRetained = true;
                        return true;
                    } catch (Throwable th) {
                        // A pre-adoption failure leaves func caller-owned. A terminal handoff marks
                        // it consumed before invoking throwing cleanup, so this catch must not
                        // close it again.
                        isRetained = model.isBetweenBoundaryFunctionConsumed();
                        throw th;
                    }
                }
            } catch (Throwable th) {
                failure = th;
                throw th;
            } finally {
                if (!isRetained) {
                    final Throwable cleanupFailure = Misc.freeBestEffort(failure, func);
                    if (failure == null) {
                        CairoException.rethrowCleanupFailure(cleanupFailure);
                    }
                }
            }
        }
        return false;
    }

    /**
     * Extracts designated-timestamp intervals from an arbitrary {@code AND}/{@code OR} subtree and
     * intersects them into {@code model}. Returns {@code true} only when the entire {@code OR}
     * subtree is completely captured (or a tautology/contradiction) and has been marked
     * {@link IntrinsicModel#TRUE} so {@link #collapseIntrinsicNodes} drops it from the residual
     * filter; returns {@code false} when the {@code OR} must stay in the residual filter (either
     * because it produced pruning-only superset intervals or because extraction declined).
     */
    private boolean tryExtractOrTimestampIntrinsics(
            TimestampDriver timestampDriver,
            AliasTranslator translator,
            IntrinsicModel model,
            ExpressionNode node,
            RecordMetadata m,
            FunctionParser functionParser,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            @Nullable TableReader reader
    ) throws SqlException {
        if (timestamp == null || !isOrOperator(node)) {
            return false;
        }
        final boolean prevIsTimestampOnly = isTimestampOnly;
        final boolean prevHasAndOffsetInOr = hasAndOffsetInOr;
        final int sharedBoundMark = sharedBoundFuncs.size();
        isTimestampOnly = true;
        hasAndOffsetInOr = false;
        final IntrinsicModel orModel = models.next();
        orModel.of(timestampTypeOf(m, reader), partitionByOf(reader), executionContext.getCairoEngine().getConfiguration());
        boolean committed = false;
        try {
            final int outcome = extractTimestampSubtree(
                    timestampDriver,
                    translator,
                    orModel,
                    node,
                    m,
                    functionParser,
                    metadata,
                    executionContext,
                    reader,
                    0
            );
            switch (outcome) {
                case BRANCH_UNCONSTRAINED -> {
                    return false;
                }
                case BRANCH_TAUTOLOGY_EXACT -> {
                    // Exact full-domain tautology (e.g. ts < t OR ts >= t): drop from residual
                    // without adding [MIN, MAX] so scans stay on FullPartitionFrameCursor.
                    clearSharedBoundHolders(sharedBoundMark);
                    orModel.clearIntervalFilters();
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    committed = true;
                    return true;
                }
                case BRANCH_EMPTY_EXACT -> {
                    rollbackSharedBounds(sharedBoundMark);
                    orModel.clearIntervalFilters();
                    model.intersectEmpty();
                    node.intrinsicValue = IntrinsicModel.TRUE;
                    committed = true;
                    return true;
                }
                case BRANCH_EMPTY_INEXACT -> {
                    // Empty on timestamp axis, but keep residual filter so non-timestamp
                    // predicates are still compiled and validated.
                    rollbackSharedBounds(sharedBoundMark);
                    orModel.clearIntervalFilters();
                    model.intersectEmptyIntervalsOnly();
                    committed = true;
                    return false;
                }
                default -> {
                    final boolean isExact = outcome == BRANCH_EXACT;
                    if (isExact) {
                        clearSharedBoundHolders(sharedBoundMark);
                    } else if (!areAllSharedBoundsStable(sharedBoundMark)) {
                        return false;
                    }
                    model.intersectModel(orModel);
                    if (model.isEmptyIntervalSet()) {
                        rollbackSharedBounds(sharedBoundMark);
                        if (isExact) {
                            model.intrinsicValue = IntrinsicModel.FALSE;
                            node.intrinsicValue = IntrinsicModel.TRUE;
                            committed = true;
                            return true;
                        }
                        committed = true;
                        return false;
                    }
                    if (isExact) {
                        node.intrinsicValue = IntrinsicModel.TRUE;
                        committed = true;
                        return true;
                    }
                    // BRANCH_SUPERSET committed: keep [sharedBoundMark .. size) tracked until
                    // extract0() finishes so reconcileSharedBounds() clears them if a later
                    // conjunct collapses model to empty.
                    committed = true;
                    return false;
                }
            }
        } finally {
            isTimestampOnly = prevIsTimestampOnly;
            try {
                if (!committed) {
                    rollbackSharedBounds(sharedBoundMark);
                    orModel.clearIntervalFilters();
                }
            } finally {
                try {
                    orModel.clear();
                } finally {
                    models.release(orModel);
                }
                if (hasAndOffsetInOr && node.intrinsicValue != IntrinsicModel.TRUE) {
                    rebuildStrandedAndOffsets(expressionNodePool, node, timestamp);
                }
                hasAndOffsetInOr = prevHasAndOffsetInOr;
            }
        }
    }

    /**
     * Removes quotes, unescapes doubled quotes and creates immutable char sequence. Unquoted values are returned verbatim.
     *
     * @param value immutable character sequence.
     * @return immutable character sequence without surrounding quote marks.
     */
    private CharSequence unquote(CharSequence value) {
        if (Chars.isQuoted(value)) {
            int hi = value.length() - 1;
            char quote = value.charAt(0);
            if (Chars.indexOf(value, 1, hi, quote) > -1) {
                return Chars.toString(value, 1, hi, quote);
            }
            return csPool.next().of(value, 1, hi - 1);
        }
        return value;
    }

    /**
     * The designated timestamp's type, taken from the reader when there is one and from the table
     * metadata otherwise. Both call sites pass the same metadata the reader would have reported, so
     * this only matters to the reader-less WAL serialisation compile.
     */
    private static int timestampTypeOf(RecordMetadata m, @Nullable TableReader reader) {
        return reader != null ? reader.getMetadata().getTimestampType() : m.getTimestampType();
    }

    /**
     * If {@code child} is the source-timestamp column literal, replaces it with
     * {@code dateadd(unit, stride, child)}; otherwise descends to wrap nested literals. Returns the
     * (possibly replaced) child to store back into the parent slot. Only a literal that names
     * {@code timestampName} is wrapped: the optimiser's own shape references only the source timestamp
     * (referencesOnlyTimestampAlias), but a hand-written and_offset mixing the timestamp with another
     * column reaches here too, and offsetting a non-timestamp value would apply dateadd to a plain
     * number - wrong rows for a numeric column, a cast error for a symbol/string one.
     */
    private static ExpressionNode wrapTimestampLiteral(
            ObjectPool<ExpressionNode> pool,
            ExpressionNode child,
            CharSequence unitToken,
            CharSequence strideToken,
            CharSequence timestampName
    ) {
        if (child == null) {
            return null;
        }
        if (child.type == ExpressionNode.LITERAL) {
            if (!Chars.equalsIgnoreCaseNc(child.token, timestampName)) {
                // Not the source timestamp - leave it untouched.
                return child;
            }
            final ExpressionNode strideNode = pool.next().of(
                    ExpressionNode.CONSTANT, strideToken, 0, child.position);
            final ExpressionNode unitNode = pool.next().of(
                    ExpressionNode.CONSTANT, unitToken, 0, child.position);
            final ExpressionNode dateadd = pool.next().of(
                    ExpressionNode.FUNCTION, "dateadd", 0, child.position);
            dateadd.paramCount = 3;
            // dateadd args are stored in reverse order: [timestamp, stride, unit]
            dateadd.args.add(child);
            dateadd.args.add(strideNode);
            dateadd.args.add(unitNode);
            return dateadd;
        }
        wrapTimestampLiterals(pool, child, unitToken, strideToken, timestampName);
        return child;
    }

    /**
     * Wraps every source-timestamp column literal in the predicate subtree with
     * {@code dateadd(unit, stride, literal)}. Only literals naming {@code timestampName} are wrapped -
     * referencesOnlyTimestampAlias (SqlOptimiser) guarantees the optimiser's own shape carries only
     * those, so this faithfully restores {@code tt = dateadd(unit, stride, source_ts)} there, while a
     * hand-written and_offset that also references another column leaves that column alone.
     */
    private static void wrapTimestampLiterals(
            ObjectPool<ExpressionNode> pool,
            ExpressionNode node,
            CharSequence unitToken,
            CharSequence strideToken,
            CharSequence timestampName
    ) {
        if (node == null) {
            return;
        }
        node.lhs = wrapTimestampLiteral(pool, node.lhs, unitToken, strideToken, timestampName);
        node.rhs = wrapTimestampLiteral(pool, node.rhs, unitToken, strideToken, timestampName);
        final ObjList<ExpressionNode> args = node.args;
        for (int i = 0, n = args.size(); i < n; i++) {
            args.setQuick(i, wrapTimestampLiteral(pool, args.getQuick(i), unitToken, strideToken, timestampName));
        }
    }

    ExpressionNode extractWithin(
            AliasTranslator translator,
            ExpressionNode node,
            RecordMetadata metadata,
            FunctionParser functionParser,
            SqlExecutionContext executionContext,
            LongList prefixes
    ) throws SqlException {
        assert stack.isEmpty();
        prefixes.clear();
        if (node == null) {
            return null;
        }

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        if (removeWithin(translator, node, metadata, functionParser, executionContext, prefixes)) {
            return null;
        }

        ExpressionNode root = node;
        stack.clear();
        while (!stack.isEmpty() || node != null) {
            if (node != null) {
                if (node.type != ExpressionNode.LITERAL && node.token != null && (isAndKeyword(node.token) || isOrKeyword(node.token))) {
                    if (!removeWithin(translator, node.rhs, metadata, functionParser, executionContext, prefixes)) {
                        stack.push(node.rhs);
                    }
                    node = removeWithin(translator, node.lhs, metadata, functionParser, executionContext, prefixes) ? null : node.lhs;
                } else {
                    node = stack.poll();
                }
            } else {
                node = stack.poll();
            }
        }

        return prefixes.size() == 0 ? root : collapseIntrinsicNodes(root, true);
    }

    private static final class SavedState {
        private final ObjList<ExpressionNode> flattenStack = new ObjList<>();
        private final ObjList<ExpressionNode> keyExclNodes = new ObjList<>();
        private final ObjList<ExpressionNode> keyNodes = new ObjList<>();
        private final ObjList<ExpressionNode> orTreeNodes = new ObjList<>();
        private final ObjList<ScalarSubQueryTimestampFunction> sharedBoundFuncs = new ObjList<>();
        private final ObjList<ExpressionNode> sharedBoundNodes = new ObjList<>();
        private final ArrayDeque<ExpressionNode> stack = new ArrayDeque<>();
        private final LongList tempInIntervals = new LongList();
        private final LongList tempInvertedIntervals = new LongList();
        private final CharSequenceHashSet tempK = new CharSequenceHashSet();
        private final CharSequenceHashSet tempKeyExcludedValues = new CharSequenceHashSet();
        private final IntList tempKeyExcludedValuePos = new IntList();
        private final IntList tempKeyExcludedValueType = new IntList();
        private final CharSequenceHashSet tempKeys = new CharSequenceHashSet();
        private final CharSequenceHashSet tempKeyValues = new CharSequenceHashSet();
        private final IntList tempKeyValuePos = new IntList();
        private final IntList tempKeyValueType = new IntList();
        private final ObjList<MonotonicTimestampFunction> tempMonotonicChain = new ObjList<>();
        private final ObjList<ExpressionNode> tempNodes = new ObjList<>();
        private final IntList tempP = new IntList();
        private final IntList tempPos = new IntList();
        private final IntList tempT = new IntList();
        private final IntList tempType = new IntList();
        private final ObjList<Function> tmpFunctions = new ObjList<>();
        private boolean allKeyExcludedValuesAreKnown;
        private boolean allKeyValuesAreKnown;
        private ObjectPool<ExpressionNode> expressionNodePool;
        private boolean hasAndOffsetInOr;
        private boolean isConstFunction;
        private boolean isInsideAndOffset;
        private boolean isScanFilterCopy;
        private boolean isTimestampOnly;
        private ScalarSubQueryTimestampFunction lastBetweenSharedFunc;
        private boolean noIndex;
        private CharSequence preferredKeyColumn;
        private long resolvedBoundConst;
        private Function resolvedBoundFunc;
        private boolean scalarBoundSpeculated;
        private CharSequence timestamp;
        private boolean useIndexedSymbolFilters;

        private void clear() {
            flattenStack.clear();
            keyExclNodes.clear();
            keyNodes.clear();
            orTreeNodes.clear();
            sharedBoundFuncs.clear();
            sharedBoundNodes.clear();
            stack.clear();
            clearBoundedLongList(tempInIntervals);
            clearBoundedLongList(tempInvertedIntervals);
            tempK.clear();
            tempKeyExcludedValues.clear();
            tempKeyExcludedValuePos.clear();
            tempKeyExcludedValueType.clear();
            tempKeys.clear();
            tempKeyValues.clear();
            tempKeyValuePos.clear();
            tempKeyValueType.clear();
            tempMonotonicChain.clear();
            tempNodes.clear();
            tempP.clear();
            clearBoundedIntList(tempPos);
            tempT.clear();
            tempType.clear();
            tmpFunctions.clear();
            expressionNodePool = null;
            lastBetweenSharedFunc = null;
            preferredKeyColumn = null;
            resolvedBoundFunc = null;
            timestamp = null;
        }
    }

    static {
        intrinsicOps.put("in", INTRINSIC_OP_IN);
        intrinsicOps.put(">", INTRINSIC_OP_GREATER);
        intrinsicOps.put(">=", INTRINSIC_OP_GREATER_EQ);
        intrinsicOps.put("<", INTRINSIC_OP_LESS);
        intrinsicOps.put("<=", INTRINSIC_OP_LESS_EQ);
        intrinsicOps.put("=", INTRINSIC_OP_EQUAL);
        intrinsicOps.put("!=", INTRINSIC_OP_NOT_EQ);
        intrinsicOps.put("not", INTRINSIC_OP_NOT);
        intrinsicOps.put("between", INTRINSIC_OP_BETWEEN);
        intrinsicOps.put("and_offset", INTRINSIC_OP_AND_OFFSET);
    }
}
