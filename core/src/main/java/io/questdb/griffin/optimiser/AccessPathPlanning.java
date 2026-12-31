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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.IntervalAnalysis;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.engine.functions.regex.MatchSymbolFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ComparisonOperator;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.IndexOrder;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortKeys;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.StorageOrderProof;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Decides how every scan of a query level, and of each sub-query it reads, reads its table, once
 * {@link OrderPlanning} has recorded what the consumers of the scan require, and records the decision on the
 * {@link ScanPlan}: the access path, the index it reads and how, the key values, sub-query or pattern that drive it,
 * the requested order it delivers, the residual it filters with and the intervals it relies on. It reads the access
 * facts of the table, the interval analysis of the predicate, the pattern declarations and the configuration; the code
 * generator builds exactly what it records.
 * <p>
 * A decision depends on where the generator builds the scan, which this pass follows as the generator walks the
 * plan: the generation depth of the query level, whether a consumer requires the designated timestamp, see
 * {@link OperatorPlanning#requiresInputTimestamp}, the intervals of a window join master that the scan of its
 * slave narrows to, and whether a HORIZON JOIN reads the time frames of the scan under the filter of its slave, see
 * {@link PlanToFactoryRules#temporalStolenFilter}, which keeps that scan on its page frames, with a constant false
 * residual where the predicate admits no row. Every scan gets an access path; a static error the generator raises
 * before it reads the decision, such as an invalid interval bound, fails planning with the same message and position.
 * Once it has planned the inputs of a node, the walk hands the node to {@link OperatorPlanning#planOperators} with the
 * timestamp requirement of its consumer, which rejects what the generator cannot build.
 */
final class AccessPathPlanning implements Mutable {
    // The time a row merge of index keys spends to sift a row through one level of its heap, in postings that a frame
    // merge drains into its bit set in the same time, as SymbolIndexTopKBenchmark measures it.
    private static final double HEAP_LEVEL_POSTING_COST = 1.5;
    // The rows of a table a scan filters in the time an index looks one symbol up in one interval.
    private static final int LOOKUP_ROW_COST = 20;
    private static final int MODEL_NONE = -1;
    private static final int PRODUCER_JOIN_INPUT = 2;
    private static final int PRODUCER_TIMESTAMP_REQUIRED = 1;
    private final ObjList<LongList> capturedIntervals = new ObjList<>();
    private final IntList capturedTypes;
    private final CairoConfiguration configuration;
    private final ObjList<BoundExpression> conjuncts;
    private final OptimiserContext context;
    private final ObjList<CursorExpression> cursors = new ObjList<>();
    private final ExpressionVisitor cursorFinder = this::findCursor;
    private final PlanExpressionVisitor subqueryCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(cursorFinder);
            return expression;
        }
    };
    private final IntList coveringColumnIndexes = new IntList();
    private final IntervalAnalysis intervals;
    private final SymbolKeyExtractor keys;
    private final IntHashSet nonFusedReadIds = new IntHashSet();
    private final ObjList<LogicalPlan> nonFusedVisited = new ObjList<>();
    private final OperatorPlanning operatorPlanning;
    private final IntHashSet prunedTimestampIds = new IntHashSet();
    private final ObjList<Subquery> subqueries = new ObjList<>();
    private final IntList tableColumnIndexes;
    private final ExpressionVisitor nonFusedExprVisitor = expression -> {
        if (expression instanceof ColumnExpression column) {
            nonFusedReadIds.add(column.getColumnId());
        } else if (expression instanceof OuterColumnExpression outer) {
            nonFusedReadIds.add(outer.getColumnId());
        } else if (expression instanceof CursorExpression cursor && cursor.getPlan() != null) {
            collectNonFusedReads(cursor.getPlan());
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor nonFusedPlanVisitor = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            nonFusedReadIds.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(nonFusedExprVisitor);
            return expression;
        }
    };
    private int searchedColumnId = -1;
    private final ExpressionVisitor columnFinder = expression -> expression instanceof ColumnExpression col
            && col.getColumnId() == searchedColumnId ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ConjunctTest unfoldedConjuncts = this::isUnfoldedConjunct;
    private IntList countKeyCounts;
    private IntList countKeyIds;
    private final ExpressionVisitor keyValueCounter = this::countKeyValueConjunct;
    private FunctionExpression foundWithin;
    private OutputSchema withinOutput;
    private final ExpressionVisitor withinFinder = this::findWithinConjunct;
    /**
     * The shared producers and decorrelation domains the walk has already planned: a producer is planned once where
     * the walk first reaches it or one of its reads, see {@link DomainReadPlan} and {@link SharedReadPlan}.
     */
    private final ObjList<LogicalPlan> walkedProducers = new ObjList<>();
    private final ObjIntHashMap<LogicalPlan> sharedProducerContext = new ObjIntHashMap<>(16, 0.5, -1);
    private int captureLevel = -1;
    private int depth;
    private int falseComparisonPosition = -1;
    private ScanPlan horizonSlaveScan;
    private boolean isCapturing;
    private boolean isJoinInput;
    private WindowJoinStep pendingStep;
    private TableAccessInfo table;

    AccessPathPlanning(
            CairoConfiguration configuration,
            OptimiserContext context,
            OperatorPlanning operatorPlanning,
            ObjList<BoundExpression> conjuncts,
            ObjList<BoundExpression> excludedConjuncts,
            IntList capturedTypes,
            IntList tableColumnIndexes
    ) {
        this.configuration = configuration;
        this.context = context;
        this.operatorPlanning = operatorPlanning;
        this.conjuncts = conjuncts;
        this.capturedTypes = capturedTypes;
        this.tableColumnIndexes = tableColumnIndexes;
        this.intervals = new IntervalAnalysis(configuration);
        this.keys = new SymbolKeyExtractor(conjuncts, excludedConjuncts);
    }

    @Override
    public void clear() {
        subqueries.clear();
        cursors.clear();
        walkedProducers.clear();
        sharedProducerContext.clear();
        capturedIntervals.clear();
        captureLevel = -1;
        depth = 0;
        falseComparisonPosition = -1;
        horizonSlaveScan = null;
        isCapturing = false;
        isJoinInput = false;
        pendingStep = null;
        table = null;
        intervals.clear();
        intervals.of(ColumnType.TIMESTAMP_MICRO);
        keys.clear();
        countKeyCounts = null;
        countKeyIds = null;
        foundWithin = null;
        withinOutput = null;
        nonFusedReadIds.clear();
        nonFusedVisited.clear();
        prunedTimestampIds.clear();
        coveringColumnIndexes.clear();
    }

    private static int keyPosition(BoundExpression expression, IntList keyIds) {
        return expression instanceof ColumnExpression column && column.isDirectReference()
                ? keyIds.indexOf(column.getColumnId(), 0, keyIds.size()) : -1;
    }

    /**
     * Adds to {@link #countKeyCounts}, by key, the values of each key a conjunct admits, as comparisons of a key to
     * constant or bind variable values list them, and stops when a disjunction or a test of a key against another
     * value or by exclusion may admit any value of a key.
     */
    private TreeWalk countKeyValueConjunct(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call)) {
            return TreeWalk.CONTINUE;
        }
        if (call.isOr()) {
            return TreeWalk.STOP;
        }
        if (call.isEquality()) {
            for (int i = 0; i < 2; i++) {
                final int key = keyPosition(call.argumentAt(i), countKeyIds);
                if (key >= 0) {
                    final BoundExpression value = call.argumentAt(1 - i);
                    if (!(value instanceof ConstantExpression) && !(value instanceof BindVariableExpression)) {
                        return TreeWalk.STOP;
                    }
                    countKeyCounts.increment(key, 1);
                }
            }
            return TreeWalk.CONTINUE;
        }
        if (call.isMembershipTest()) {
            final int key = keyPosition(call.argumentAt(0), countKeyIds);
            if (key >= 0) {
                for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
                    if (call.argumentAt(i) instanceof CursorExpression) {
                        return TreeWalk.STOP;
                    }
                }
                countKeyCounts.increment(key, call.getArgumentCount() - 1);
            }
            return TreeWalk.CONTINUE;
        }
        if (call.getComparisonOperator() == ComparisonOperator.NOT_EQUAL) {
            return keyPosition(call.argumentAt(0), countKeyIds) < 0 && keyPosition(call.argumentAt(1), countKeyIds) < 0
                    ? TreeWalk.CONTINUE : TreeWalk.STOP;
        }
        if (call.isNot()) {
            return call.argumentAt(0) instanceof FunctionExpression negated && negated.isMembershipTest()
                    && keyPosition(negated.argumentAt(0), countKeyIds) < 0
                    ? TreeWalk.CONTINUE : TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * Records on the scan how many values of each LATEST BY key the residual admits, see
     * {@link ScanPlan#getLatestKeyValueCounts}: those the conjuncts over the key list, and {@link Integer#MAX_VALUE}
     * for a key no conjunct bounds or for every key when one conjunct may admit any value.
     */
    private void recordKeyValueCounts(ScanPlan scan, BoundExpression residual, IntList keyIds) {
        final IntList counts = scan.getLatestKeyValueCounts();
        counts.setAll(keyIds.size(), 0);
        countKeyIds = keyIds;
        countKeyCounts = counts;
        final boolean isBounded;
        try {
            isBounded = LogicalPlans.walkConjuncts(residual, keyValueCounter);
        } finally {
            countKeyIds = null;
            countKeyCounts = null;
        }
        if (!isBounded) {
            counts.setAll(keyIds.size(), Integer.MAX_VALUE);
        }
        for (int i = 0, n = counts.size(); i < n; i++) {
            if (counts.getQuick(i) == 0) {
                counts.setQuick(i, Integer.MAX_VALUE);
            }
        }
    }

    /**
     * The direction in which to read the rows of each index key, which the index keeps in the order the table keeps
     * them in, so that they come out in the order the consumers request of their key at {@code position}, as the scan
     * is declared to read them, see {@link StorageOrderProof#declaredKeyRowsReadDirection}; null when no such read
     * delivers it.
     */
    private static @Nullable SortDirection keyRowsReadDirection(ScanPlan scan, SortKeys order, int position) {
        return StorageOrderProof.declaredKeyRowsReadDirection(scan, order.getColumnIds().getQuick(position), order.getDirections().getQuick(position));
    }

    /**
     * The row count a filter over the scan may stop after, when the consumer's LIMIT is a plain count.
     */
    private static BoundExpression limitCount(ScanPlan scan) {
        return scan.getLimitHi() == null ? scan.getLimitLo() : null;
    }

    private void capture(boolean hasModel) {
        if (!isCapturing || !hasModel) {
            return;
        }
        final LongList captured = capturedIntervals.getQuick(captureLevel);
        captured.clear();
        intervals.copyStaticBounds(captured);
        capturedTypes.setQuick(captureLevel, intervals.getTimestampType());
    }

    /**
     * The first top-level within() conjunct whose GeoHash prefixes are all constants the column takes, or null.
     */
    private FunctionExpression collectWithin(BoundExpression predicate, OutputSchema output) {
        if (predicate == null) {
            return null;
        }
        withinOutput = output;
        foundWithin = null;
        try {
            LogicalPlans.walkConjuncts(predicate, withinFinder);
            return foundWithin;
        } finally {
            withinOutput = null;
            foundWithin = null;
        }
    }

    private TreeWalk findWithinConjunct(BoundExpression predicate) {
        if (predicate instanceof FunctionExpression call
                && call.getPatternMatch() == FunctionFactory.PatternMatch.GEOHASH_PREFIX
                && call.argumentAt(0) instanceof ColumnExpression column
                && withinOutput.getColumnIndexById(column.getColumnId()) >= 0
                && PlanToFactoryRules.hasConstantWithinPrefixes(call)) {
            foundWithin = call;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk findCursor(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor) {
            cursors.add(cursor);
            return TreeWalk.SKIP_CHILDREN;
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * Folds the comparisons of a column with itself among the conjuncts of the predicate: one that holds drops out, and
     * one that fails turns the predicate into a constant false at the position of the first such comparison.
     */
    private BoundExpression foldSelfComparisons(BoundExpression predicate) throws SqlException {
        falseComparisonPosition = -1;
        final BoundExpression folded = context.getRewriter().retainConjuncts(predicate, unfoldedConjuncts);
        return falseComparisonPosition < 0 ? folded : context.getRewriter().newFalseConstant(falseComparisonPosition);
    }

    private boolean isIndexedSymbolColumn(BoundExpression expression, OutputSchema output) {
        return expression instanceof ColumnExpression column && column.isDirectReference() && ColumnType.isSymbol(column.getDataType())
                && table.isIndexed(tableColumnIndex(output, column.getColumnId()));
    }

    private boolean isIndexedSymbolPattern(BoundExpression expression, OutputSchema output) {
        if (expression instanceof FunctionExpression call && call.getArgumentCount() == 2) {
            final FunctionFactory.PatternMatch match = call.getPatternMatch();
            return (match == FunctionFactory.PatternMatch.LIKE || match == FunctionFactory.PatternMatch.REGEX)
                    && isIndexedSymbolColumn(call.argumentAt(0), output);
        }
        return false;
    }

    /**
     * Whether an index of the column, which looks every symbol up in each interval, costs more than a scan of the whole
     * table when each interval is a single timestamp, whose rows alone the scan reads.
     */
    private boolean isKeyLookupCostly(TableAccessInfo table, int tableColumnIndex) {
        return intervals.isStaticPoints()
                && (long) intervals.getStaticIntervals().size() / 2 * table.getSymbolCount(tableColumnIndex) * LOOKUP_ROW_COST > table.getRowCount();
    }

    private boolean isNegatedIndexedSymbolPattern(BoundExpression expression, OutputSchema output) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        return call.isNot() && isIndexedSymbolPattern(call.argumentAt(0), output)
                || MatchSymbolFunctionFactory.isNotMatch(call) && isIndexedSymbolColumn(call.argumentAt(0), output);
    }

    private boolean isSymbolKeySetProviderDeclared(FunctionExpression pattern, OutputSchema output) {
        final FunctionExpression positive = MatchSymbolFunctionFactory.positivePattern(pattern);
        final boolean isSymbolTableStatic = table.isSymbolTableStatic(tableColumnIndex(output, ((ColumnExpression) positive.argumentAt(0)).getColumnId()));
        return MatchSymbolFunctionFactory.positivePatternFactory(pattern).isSymbolKeySetProvider(positive.getArguments(), isSymbolTableStatic);
    }

    /**
     * True when the consumers of the scan stop after a short prefix of its rows in table order: they order the rows by
     * the order the table keeps its rows in, read forward, first, and keep a positive constant count of them, so that
     * a sort over the scan stops once the stored order passes the last row it keeps, and the count is short enough
     * that a row by row
     * merge of {@code keyCount} keys reads it faster than a merge of whole page frames.
     * <p>
     * The frame merge drains every posting of a page frame into a bit set before it returns the frame's first row. The
     * row merge reads only the postings of the prefix, but sifts each of them through the {@code ceil(log2(keyCount))}
     * levels of its heap, at {@link #HEAP_LEVEL_POSTING_COST} drained postings a level. Over a frame of {@code P}
     * postings, the row merge reads a prefix of {@code R} postings faster only while
     * {@code R * (1 + HEAP_LEVEL_POSTING_COST * levels) < P}. The rule bounds {@code P} by
     * {@code cairo.sql.page.frame.max.rows}, the most rows a page frame holds, and {@code R} from below by the count,
     * so the frame merge reads a count at or above the bound faster whatever the data. Below it, the row merge wins on
     * a full frame of dense keys, where the frame merge drains postings the sort never reads, and loses at most its
     * sifts on smaller frames, sparser keys or a selective residual.
     */
    private boolean isTableOrderPrefixRead(ScanPlan scan, int keyCount) {
        final SortKeys order = scan.getRequestedOrder();
        if (order.size() == 0
                || StorageOrderProof.readDirection(scan, scan, order.getColumnIds().getQuick(0), order.getDirections().getQuick(0)) != SortDirection.ASCENDING
                || !OperatorPlanning.isTopKCount(scan.getLimitLo(), scan.getLimitHi())) {
            return false;
        }
        final int levels = 32 - Integer.numberOfLeadingZeros(Math.max(keyCount, 2) - 1);
        final long count = LogicalPlans.limitValue((ConstantExpression) scan.getLimitLo());
        return count * (1 + HEAP_LEVEL_POSTING_COST * levels) < configuration.getSqlPageFrameMaxRows();
    }

    /**
     * Drops a comparison of a column with itself that holds, and records where the first one that fails is.
     */
    private boolean isUnfoldedConjunct(BoundExpression conjunct) {
        if (!(conjunct instanceof FunctionExpression call)) {
            return true;
        }
        return switch (LogicalPlans.selfComparison(call)) {
            case LogicalPlans.SELF_COMPARISON_TRUE -> false;
            case LogicalPlans.SELF_COMPARISON_FALSE -> {
                if (falseComparisonPosition < 0) {
                    falseComparisonPosition = call.getPosition();
                }
                yield true;
            }
            default -> true;
        };
    }

    /**
     * The direction in which the scan can read the rows of several keys from the index: the heap that merges them walks
     * each key forward, while the batch engine reads them in the direction of the scan.
     */
    private SortDirection mergedReadDirection(ScanPlan scan) {
        return context.isBatch() ? scan.getScanDirection() : SortDirection.ASCENDING;
    }

    private void planIndexed(ScanPlan scan, BoundExpression residual, @Nullable BoundExpression frameResidual, boolean hasModel, boolean isTimestampRequired) {
        final OutputSchema output = scan.getOutput();
        final int keyId = keys.getColumnId();
        final int tableKeyIndex = tableColumnIndex(output, keyId);
        final int keyCount = keys.getValues().size();
        final boolean isSinglePartition = hasModel
                ? intervals.allIntervalsHitOnePartition(table.getPartitionedBy()) : table.getPartitionedBy() == PartitionBy.NONE;
        final SortKeys order = scan.getRequestedOrder();
        final int orderCount = order.size();
        IndexOrder indexOrder = IndexOrder.NONE;
        final SortDirection readDirection = keyCount == 1 ? scan.getScanDirection() : mergedReadDirection(scan);
        SortDirection indexDirection = readDirection;
        boolean isTimestampDropped = false;
        // A sort keeps the row ids of a read that a nested loop repeats, where the key order of the index reads the index and
        // the rows again each time.
        if (isSinglePartition && !isTimestampRequired && !scan.isRewound() && orderCount > 0 && orderCount < 3
                && order.getColumnIds().getQuick(0) == keyId) {
            isTimestampDropped = true;
            if (orderCount == 1) {
                indexOrder = IndexOrder.KEY;
            } else {
                // each key's rows come in the order the table keeps them in
                final SortDirection read = keyRowsReadDirection(scan, order, 1);
                if (read != null) {
                    indexOrder = IndexOrder.KEY;
                    indexDirection = read;
                    scan.setScanDirection(indexDirection);
                }
            }
        }
        final SortDirection storedRead = indexOrder == IndexOrder.NONE && orderCount == 1
                ? StorageOrderProof.declaredReadDirection(scan, scan, order.getColumnIds().getQuick(0), order.getDirections().getQuick(0)) : null;
        if (storedRead != null && (keyCount == 1 || storedRead == SortDirection.ASCENDING || storedRead == readDirection)) {
            indexOrder = IndexOrder.STORED;
            indexDirection = storedRead;
        }
        if (indexOrder == IndexOrder.NONE && keyCount != 1) {
            // a read of excluded keys merges the other keys of the symbol table
            indexOrder = unrequestedIndexOrder(scan, keyCount == 0 ? table.getSymbolCount(tableKeyIndex) : keyCount);
        }
        scan.setTimestampDropped(isTimestampDropped);
        final int truth = LogicalPlans.constantTruth(residual);
        if (truth == 0) {
            scan.setAccessPath(ScanPlan.AccessPath.EMPTY, null);
            return;
        }
        final BoundExpression filter = truth == 1 ? null : residual;
        scan.setIndexOrder(indexOrder, indexDirection);
        if (keyCount == 0) {
            scan.setExcludedKeys(keys.getExcludedValues());
            scan.setIndex(keyId, ScanPlan.IndexRead.INDEX);
            scan.setAccessPath(ScanPlan.AccessPath.EXCLUDED_SYMBOL_INDEX, filter);
            return;
        }
        scan.setIndexKeys(keys.getValues());
        scan.setAccessPath(ScanPlan.AccessPath.SYMBOL_INDEX, filter);
        final boolean isCovering = context.getExecutionContext().isCoveringIndexEnabled() && !scan.isUpdate()
                && (keyCount == 1 || indexOrder != IndexOrder.KEY) && !scan.hasHint(ScanPlan.HINT_NO_COVERING)
                && isCoveringForScan(scan, tableKeyIndex, isTimestampRequired, frameResidual)
                && isCoveringRandomAccessSatisfied(scan, false);
        scan.setIndex(keyId, isCovering ? ScanPlan.IndexRead.COVERING : ScanPlan.IndexRead.INDEX);
        scan.setCoveringReadReversible(context.isBatch());
    }

    /**
     * True when a covering index scan on {@code scan} satisfies a row-id consumer above it, see
     * {@link ScanPlan#isRowIdRead}. A HORIZON JOIN, or the aggregate over it, keeps its covering master as
     * {@link JoinOperatorPlanning} handles it; any other row-id consumer needs random access from the scan itself
     * (through a parallel filter over its residual, or over a pattern scan) or from a parallel frame reader above a
     * covering scan without a residual or backup.
     */
    private boolean isCoveringRandomAccessSatisfied(ScanPlan scan, boolean isLatestBy) {
        if (!scan.isRowIdRead()) {
            return true;
        }
        final LogicalPlan frameReader = scan.getRowIdFrameReader();
        if (frameReader instanceof HorizonJoinPlan || frameReader instanceof AggregatePlan) {
            return true;
        }
        if (isLatestBy) {
            return false;
        }
        if (scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_PATTERN) {
            return context.isParallelFilterEnabled();
        }
        assert scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_INDEX;
        return scan.getResidual() == null
                ? !scan.hasCoveringBackup() && operatorPlanning.isParallelFrameReader(frameReader)
                : context.isParallelFilterEnabled() && OperatorPlanning.isParallelResidual(scan);
    }

    private void planLatestBy(
            ScanPlan scan,
            LatestByPlan latest,
            BoundExpression residual,
            @Nullable BoundExpression preLatestResidual,
            SymbolKeyExtractor latestKeys,
            FunctionExpression within,
            boolean hasExtractor
    ) {
        final OutputSchema output = scan.getOutput();
        final IntList keyIds = latest.getKeyColumnIds();
        final boolean hasKey = keyIds.size() > 0;
        final int keyId = hasKey ? keyIds.getQuick(0) : -1;
        final int tableKeyIndex = hasKey ? tableColumnIndex(output, keyId) : -1;
        final boolean isIndexAllowed = !scan.hasHint(ScanPlan.HINT_NO_INDEX);
        final boolean isIndexed = hasKey && isIndexAllowed && table.isIndexed(tableKeyIndex);
        final boolean isSingleKeyBitmap = (!hasExtractor || configuration.useWithinLatestByOptimisation()) && isIndexAllowed
                && keyIds.size() == 1 && table.getIndexType(tableKeyIndex) == IndexType.BITMAP;
        if (residual != null && residual == within && (latestKeys == null || !latestKeys.hasKey() && latestKeys.getSubquery() == null)
                && isSingleKeyBitmap) {
            residual = null;
            scan.setWithin(within);
        }
        final CursorExpression keySubquery = latestKeys == null ? null : latestKeys.getSubquery();
        if (keySubquery != null) {
            scan.setKeySubquery(keySubquery);
            scan.setIndex(keyId, isIndexed ? ScanPlan.IndexRead.INDEX : ScanPlan.IndexRead.NONE);
            scan.setAccessPath(ScanPlan.AccessPath.LATEST_BY_SUBQUERY, residual);
            return;
        }
        if (LogicalPlans.constantTruth(residual) == 0) {
            scan.setAccessPath(ScanPlan.AccessPath.EMPTY, null);
            return;
        }
        final int valueCount = latestKeys == null ? 0 : latestKeys.getValues().size();
        final int excludedCount = latestKeys == null ? 0 : latestKeys.getExcludedValues().size();
        if (valueCount > 0 || excludedCount > 0) {
            final boolean isCovered = context.getExecutionContext().isCoveringIndexEnabled() && !scan.hasHint(ScanPlan.HINT_NO_COVERING)
                    && table.isCovering(tableKeyIndex, tableColumnIndexes)
                    && isCoveringRandomAccessSatisfied(scan, true);
            scan.setIndexKeys(latestKeys.getValues());
            scan.setExcludedKeys(latestKeys.getExcludedValues());
            scan.setIndex(keyId, !isIndexed || excludedCount > 0 ? ScanPlan.IndexRead.NONE
                    : isCovered ? ScanPlan.IndexRead.COVERING : ScanPlan.IndexRead.INDEX);
            // In batch mode without an index, keep the selective symbol filter on the scan so BatchFilter
            // runs SIMD filtering, late materialisation, Parquet dictionary pruning and missing-symbol early-exit
            // ahead of LatestOn, while LatestOn still stops once all listed keys are found.
            final BoundExpression effectiveResidual = context.isBatch() && !isIndexed && valueCount > 0
                    && excludedCount == 0 && preLatestResidual != null ? preLatestResidual : residual;
            scan.setAccessPath(valueCount == 1 && excludedCount == 0 ? ScanPlan.AccessPath.LATEST_BY_VALUE : ScanPlan.AccessPath.LATEST_BY_VALUES,
                    effectiveResidual);
            return;
        }
        if (residual == null && isSingleKeyBitmap) {
            scan.setIndex(keyId, ScanPlan.IndexRead.INDEX);
            scan.setAccessPath(ScanPlan.AccessPath.LATEST_BY_ALL_INDEXED, null);
            return;
        }
        if (keyIds.size() == 1 && ColumnType.isSymbol(table.getColumnType(tableKeyIndex)) && table.isSymbolTableStatic(tableKeyIndex)) {
            scan.setAccessPath(ScanPlan.AccessPath.LATEST_BY_STATIC_SYMBOL, residual);
            return;
        }
        boolean hasOnlySymbolKeys = hasKey;
        for (int i = 0, n = keyIds.size(); i < n; i++) {
            hasOnlySymbolKeys &= ColumnType.isSymbol(table.getColumnType(tableColumnIndex(output, keyIds.getQuick(i))));
        }
        scan.setAccessPath(hasOnlySymbolKeys ? ScanPlan.AccessPath.LATEST_BY_SYMBOLS : ScanPlan.AccessPath.LATEST_BY_ALL, residual);
        if (hasOnlySymbolKeys && residual != null) {
            recordKeyValueCounts(scan, residual, keyIds);
        }
    }

    /**
     * Plans the indexed SYMBOL pattern access path and returns true, or returns false, recording nothing, when no
     * pattern conjunct can drive the scan, or when only a backward read of the table's stored order serves the order the
     * consumers request, which the merge of the keys does not deliver, see {@link #mergedReadDirection}: the order has
     * no LIMIT, or a parallel top-K would implement its LIMIT over every page frame of the table.
     */
    private boolean planPattern(ScanPlan scan, BoundExpression residual, boolean isTimestampRequired) throws SqlException {
        final SortDirection readDirection = mergedReadDirection(scan);
        if (scan.getStoredReadDirection() == SortDirection.DESCENDING && readDirection != SortDirection.DESCENDING
                && (scan.getLimitLo() == null || context.isParallelTopKEnabled()
                && OperatorPlanning.isTopKCount(scan.getLimitLo(), scan.getLimitHi()))) {
            return false;
        }
        final OutputSchema output = scan.getOutput();
        conjuncts.clear();
        LogicalPlans.collectConjuncts(residual, conjuncts);
        int patternIndex = -1;
        boolean isNegated = false;
        for (int i = 0, n = conjuncts.size(); i < n && patternIndex < 0; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            if (isIndexedSymbolPattern(conjunct, output)) {
                patternIndex = i;
            } else if (isNegatedIndexedSymbolPattern(conjunct, output)) {
                patternIndex = i;
                isNegated = true;
            }
        }
        if (patternIndex < 0 || !context.isBatch() && limitCount(scan) != null && LogicalPlans.mayBeNegativeLimit(scan.getLimitLo())) {
            return false;
        }
        final FunctionExpression pattern = (FunctionExpression) conjuncts.getQuick(patternIndex);
        if (!isSymbolKeySetProviderDeclared(pattern, output)) {
            return false;
        }
        final int keyId = ((ColumnExpression) MatchSymbolFunctionFactory.positivePattern(pattern).argumentAt(0)).getColumnId();
        final int symbolCount = table.getSymbolCount(tableColumnIndex(output, keyId));
        scan.setKeyPattern(pattern);
        scan.setIndexOrder(scan.isStoredOrderRequested() ? IndexOrder.TABLE
                : unrequestedIndexOrder(scan, symbolCount), readDirection);
        scan.setAccessPath(ScanPlan.AccessPath.SYMBOL_PATTERN, residual);
        final boolean isCovering = context.getExecutionContext().isCoveringIndexEnabled() && !scan.hasHint(ScanPlan.HINT_NO_COVERING)
                && !isNegated && isCoveringForScan(scan, tableColumnIndex(output, keyId), isTimestampRequired, null)
                && isCoveringRandomAccessSatisfied(scan, false);
        scan.setIndex(keyId, isCovering ? ScanPlan.IndexRead.COVERING : ScanPlan.IndexRead.INDEX);
        return true;
    }

    /**
     * Mirrors the generator's posting-index DISTINCT: a single SYMBOL key without aggregates over a scan of a posting
     * index, whose predicate, if any, the intervals implement whole and leave non-empty, unless it is cheaper to read
     * the rows, see {@link #isKeyLookupCostly}.
     */
    private boolean planPosting(AggregatePlan aggregate) throws SqlException {
        if (aggregate.getAggregates().size() != 0 || aggregate.getGroupingExpressions().size() != 1 || aggregate.hasGroupingSets()
                || !(aggregate.getGroupingExpressions().getQuick(0) instanceof ColumnExpression key)
                || key.getDataType() != ColumnType.SYMBOL || !context.getExecutionContext().isCoveringIndexEnabled()) {
            return false;
        }
        LogicalPlan source = aggregate.getChild();
        if (source.isSharedProducer()) {
            return false;
        }
        BoundExpression predicate = null;
        if (source instanceof FilterPlan filter) {
            predicate = filter.getPredicate();
            source = filter.getChild();
        }
        if (!(source instanceof ScanPlan scan) || scan.isSharedProducer() || scan.isSequencedUpdate() || scan.hasHint(ScanPlan.HINT_NO_COVERING)
                || scan.hasHint(ScanPlan.HINT_NO_INDEX)) {
            return false;
        }
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final OutputSchema output = scan.getOutput();
        final boolean isOverridden = executionContext.isOverriddenIntrinsics(scan.getTableToken());
        boolean hasExtractor = predicate != null;
        if (predicate != null) {
            if (scan.getNativeTimestampColumnId() < 0) {
                return false;
            }
            intervals.analyse(predicate, scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(),
                    context.getTableAccessInfo(scan).hasParquetPartitions(), depth, context.getRewriter(), context.isBatch());
            if (intervals.getResidual() != null) {
                return false;
            }
        }
        if (isOverridden) {
            if (scan.getNativeTimestampColumnId() < 0) {
                return false;
            }
            if (!hasExtractor) {
                intervals.of(scan.getNativeTimestampType());
                hasExtractor = true;
            }
            intervals.override(scan.getTableToken(), executionContext);
        }
        final TableAccessInfo table = context.getTableAccessInfo(scan);
        final int index = table.getColumnIndex(output.getColumnName(output.getColumnIndexById(key.getColumnId())));
        assert index > -1 : "bound column is missing from its table version";
        if (!IndexType.isPosting(table.getIndexType(index))
                || hasExtractor && (!intervals.hasIntervalFilters() || intervals.isIntrinsicFalse()
                || intervals.isStatic() && intervals.getStaticIntervals().size() == 0
                || isKeyLookupCostly(table, index))) {
            return false;
        }
        scan.clearAccessPath();
        scan.setDepth(depth);
        scan.setHasParquetPartitions(table.hasParquetPartitions());
        scan.setIntervalScan(hasExtractor ? intervals.getIntervalScan() : ScanPlan.IntervalScan.NONE, intervals.getStaticIntervals(), predicate);
        scan.setAccessPath(ScanPlan.AccessPath.POSTING_DISTINCT, null);
        scan.setIndex(key.getColumnId(), ScanPlan.IndexRead.INDEX);
        return true;
    }

    private void planScan(ScanPlan scan, BoundExpression predicate, LatestByPlan latest, boolean isTimestampRequired) throws SqlException {
        final WindowJoinStep step = pendingStep;
        pendingStep = null;
        scan.clearAccessPath();
        scan.setDepth(depth);
        table = null;
        try {
            planTableScan(scan, predicate, latest, step, isTimestampRequired);
            tryPruneDeadTimestamp(scan, isTimestampRequired);
            ParquetPushdownPlanning.plan(scan, context.isParquetRowGroupPruningEnabled());
        } finally {
            table = null;
        }
    }

    /**
     * Plans the sub-queries of a scan the generator builds with the operator over it, {@code input}, read directly or
     * through one filter.
     */
    private void planScanSubqueries(LogicalPlan input, ScanPlan scan) throws SqlException {
        if (input != scan) {
            planSubqueries(input);
        }
        planSubqueries(scan);
    }

    private void planSubqueries(LogicalPlan plan) throws SqlException {
        final int mark = cursors.size();
        try {
            plan.visitReads(subqueryCollector);
            for (int i = mark, n = cursors.size(); i < n; i++) {
                final Subquery subquery = cursors.getQuick(i).getSubquery();
                if (subqueries.indexOf(subquery) >= 0) {
                    continue;
                }
                subqueries.add(subquery);
                final int savedDepth = depth;
                final boolean wasCapturing = isCapturing;
                final boolean wasJoinInput = isJoinInput;
                final WindowJoinStep savedStep = pendingStep;
                final int enclosingFrameLo = operatorPlanning.enterFrame();
                depth = savedDepth + 1;
                isCapturing = false;
                isJoinInput = false;
                pendingStep = null;
                try {
                    nonFusedVisited.clear();
                    collectSharedProducerContext(subquery.getRoot(), false, false);
                    operatorPlanning.countSharedConsumers(subquery.getRoot());
                    walk(subquery.getRoot(), false);
                } finally {
                    depth = savedDepth;
                    isCapturing = wasCapturing;
                    isJoinInput = wasJoinInput;
                    pendingStep = savedStep;
                    operatorPlanning.exitFrame(enclosingFrameLo);
                }
            }
        } finally {
            cursors.set(mark, cursors.size(), null);
            cursors.setPos(mark);
        }
    }

    /**
     * Mirrors the generator's scan of a table: the intervals and keys the predicate implies, then the access path they
     * and the table allow; raises the error the generator raises before it reads the decision.
     */
    private void planTableScan(
            ScanPlan scan,
            BoundExpression predicate,
            LatestByPlan latest,
            WindowJoinStep step,
            boolean isTimestampRequired
    ) throws SqlException {
        final SqlExecutionContext executionContext = context.getExecutionContext();
        final OutputSchema output = scan.getOutput();
        final int timestampType = scan.getNativeTimestampType();
        final boolean isSequencedUpdate = scan.isSequencedUpdate();
        final boolean isLiveView = scan.getTableToken().isLiveView();
        BoundExpression residual = null;
        BoundExpression preLatestResidual = null;
        BoundExpression intervalPredicate = null;
        SymbolKeyExtractor latestKeys = null;
        FunctionExpression within = null;
        boolean hasExtractor = predicate != null;
        if (predicate != null) {
            if (latest != null && configuration.useWithinLatestByOptimisation()) {
                within = collectWithin(predicate, output);
            }
            if (scan.getNativeTimestampColumnId() >= 0) {
                intervals.analyse(predicate, scan.getNativeTimestampColumnId(), scan.getNativeTimestampType(),
                        !isSequencedUpdate && context.getTableAccessInfo(scan).hasParquetPartitions(), depth, context.getRewriter(), context.isBatch());
                residual = intervals.getResidual();
                intervalPredicate = predicate;
            } else {
                intervals.of(timestampType);
                residual = predicate;
            }
            residual = foldSelfComparisons(residual);
            preLatestResidual = residual;
            if (latest != null) {
                final int candidateColumnId = latest.getKeyColumnIds().size() == 1 ? latest.getKeyColumnIds().getQuick(0) : -1;
                residual = keys.extract(residual, candidateColumnId, context.getRewriter());
                latestKeys = keys;
            }
        }
        final boolean isOverridden = executionContext.isOverriddenIntrinsics(scan.getTableToken()) && !isSequencedUpdate;
        final boolean isMerged = step != null && !isSequencedUpdate && capturedTypes.getQuick(captureLevel) == timestampType;
        if (isOverridden || isMerged) {
            if (!hasExtractor) {
                intervals.of(timestampType);
                hasExtractor = true;
            }
            if (isOverridden) {
                intervals.override(scan.getTableToken(), executionContext);
            }
            if (isMerged) {
                final long hi = step.getIntervalHi(timestampType);
                final long lo = step.getIntervalLo(timestampType);
                final LongList masterIntervals = capturedIntervals.getQuick(captureLevel);
                intervals.merge(masterIntervals, lo, hi);
                scan.setJoinIntervals(step, masterIntervals);
            }
        }
        if (isSequencedUpdate) {
            scan.setAccessPath(ScanPlan.AccessPath.UPDATE_STUB, null);
            return;
        }
        final boolean hasModel = hasExtractor && intervals.hasIntervalFilters();
        scan.setIntervalScan(hasExtractor ? intervals.getIntervalScan() : ScanPlan.IntervalScan.NONE, intervals.getStaticIntervals(), intervalPredicate);
        table = context.getTableAccessInfo(scan);
        scan.setHasDelta(table.hasDelta());
        scan.setHasParquetPartitions(table.hasParquetPartitions());
        tableColumnIndexes.clear();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnIndex = table.getColumnIndex(output.getColumnName(i));
            assert columnIndex > -1 : "bound column is missing from its table version";
            tableColumnIndexes.add(columnIndex);
        }
        final boolean isHorizonSlave = scan == horizonSlaveScan;
        if (hasExtractor && intervals.isIntrinsicFalse() || latestKeys != null && latestKeys.isFalse()) {
            if (isHorizonSlave) {
                scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, context.getRewriter().newFalseConstant(scan.getPosition()));
            } else {
                scan.setAccessPath(ScanPlan.AccessPath.EMPTY, null);
            }
            return;
        }
        if (latest != null) {
            planLatestBy(scan, latest, residual, preLatestResidual, latestKeys, within, hasExtractor);
            capture(hasModel);
            return;
        }
        final BoundExpression frameResidual = residual;
        if (isLiveView) {
            residual = null;
        }
        if (isHorizonSlave) {
            scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, isLiveView ? frameResidual : residual);
            capture(hasModel);
            return;
        }
        if (residual != null && !scan.hasHint(ScanPlan.HINT_NO_INDEX)) {
            residual = keys.extractIndexed(residual, output, tableColumnIndexes, table, context.getRewriter());
            if (keys.isFalse()) {
                scan.setAccessPath(ScanPlan.AccessPath.EMPTY, null);
                return;
            }
            final CursorExpression keySubquery = keys.getSubquery();
            if (keySubquery != null) {
                // the merge walks the rows of the keys in the direction of the frames
                scan.setScanDirection(mergedReadDirection(scan));
                scan.setIndexOrder(IndexOrder.NONE, scan.getScanDirection());
                scan.setKeySubquery(keySubquery);
                scan.setIndex(keys.getColumnId(), ScanPlan.IndexRead.INDEX);
                scan.setAccessPath(ScanPlan.AccessPath.SYMBOL_SUBQUERY, residual);
                capture(hasModel);
                return;
            }
            if (!keys.hasKey() && configuration.isSymbolPatternIndexEnabled() && !scan.isUpdate()
                    && !scan.hasHint(ScanPlan.HINT_NO_SYMBOL_PATTERN_INDEX) && planPattern(scan, residual, isTimestampRequired)) {
                capture(hasModel);
                return;
            }
            if (keys.hasKey()) {
                if (keys.getValues().size() > 0 || table.getSymbolCount(tableColumnIndex(output, keys.getColumnId()))
                        < configuration.getMaxSymbolNotEqualsCount()) {
                    planIndexed(scan, residual, frameResidual, hasModel, isTimestampRequired);
                    if (scan.getAccessPath() != ScanPlan.AccessPath.EMPTY) {
                        scan.setFrameResidual(frameResidual);
                    }
                    capture(hasModel);
                    return;
                }
                residual = restoreExclusions(residual);
            }
        }
        final int sortedKeyIndex = sortedSymbolIndexKey(scan, residual, hasModel, isTimestampRequired);
        if (sortedKeyIndex >= 0) {
            scan.setTimestampDropped(true);
            scan.setIndex(output.getColumnId(sortedKeyIndex), ScanPlan.IndexRead.INDEX);
            final SortDirection indexDirection = scan.getRequestedOrder().size() == 2
                    ? keyRowsReadDirection(scan, scan.getRequestedOrder(), 1) : SortDirection.ASCENDING;
            scan.setScanDirection(indexDirection);
            scan.setIndexOrder(IndexOrder.KEY, indexDirection);
            scan.setAccessPath(ScanPlan.AccessPath.SORTED_SYMBOL_INDEX, isLiveView ? frameResidual : null);
        } else {
            scan.setAccessPath(ScanPlan.AccessPath.PAGE_FRAMES, isLiveView ? frameResidual : residual);
        }
        capture(hasModel);
    }

    private BoundExpression restoreExclusions(BoundExpression residual) throws SqlException {
        final ObjList<BoundExpression> excluded = keys.getExcludedConjuncts();
        BoundExpression restored = residual;
        // the extraction reads the conjuncts from the last to the first
        for (int i = excluded.size() - 1; i > -1; i--) {
            restored = context.getRewriter().combineConjunction(restored, excluded.getQuick(i), 0);
        }
        return restored;
    }

    /**
     * The output index of the key a single-partition scan can read the requested order of from its bitmap index, or
     * -1. Without the index, a sort orders the rows, which is cheaper when {@link #isKeyLookupCostly} says so, except
     * over a join, where the sort would order the rows of the join.
     */
    private int sortedSymbolIndexKey(ScanPlan scan, BoundExpression residual, boolean hasModel, boolean isTimestampRequired) {
        final SortKeys order = scan.getRequestedOrder();
        if (residual != null || !hasModel || order.isEmpty() || isTimestampRequired || scan.isRewound() || scan.hasHint(ScanPlan.HINT_NO_INDEX) || scan.isUpdate()
                || !intervals.allIntervalsHitOnePartition(table.getPartitionedBy())) {
            return -1;
        }
        final int count = order.getColumnIds().size();
        // each key's rows come in the order the table keeps them in
        if (count > 2 || count == 2 && keyRowsReadDirection(scan, order, 1) == null) {
            return -1;
        }
        final int index = scan.getOutput().getColumnIndexById(order.getColumnIds().getQuick(0));
        if (index < 0) {
            return -1;
        }
        final int tableIndex = tableColumnIndexes.getQuick(index);
        return table.getIndexType(tableIndex) == IndexType.BITMAP && (isJoinInput || !isKeyLookupCostly(table, tableIndex)) ? index : -1;
    }

    /**
     * The index in the table of the scan column {@code columnId}.
     */
    private int tableColumnIndex(OutputSchema output, int columnId) {
        return tableColumnIndexes.getQuick(output.getColumnIndexById(columnId));
    }

    /**
     * The order a read of a list of {@code keyCount} keys emits its rows in when it delivers no requested order: merged
     * row by row in table order when the consumers require the order or stop after a short prefix of it, see
     * {@link #isTableOrderPrefixRead}, key by key within each page frame when an aggregate without keys folds the rows,
     * and merged frame by frame in table order otherwise.
     */
    private IndexOrder unrequestedIndexOrder(ScanPlan scan, int keyCount) {
        return switch (scan.getRowOrder()) {
            case REQUIRED -> IndexOrder.TABLE;
            case ANY_SINGLE_GROUP -> IndexOrder.KEY_PER_FRAME;
            case ANY -> isTableOrderPrefixRead(scan, keyCount) ? IndexOrder.TABLE : IndexOrder.TABLE_PER_FRAME;
        };
    }

    /**
     * Plans the scans under the node, each input of which requires its designated timestamp as
     * {@link OperatorPlanning#requiresInputTimestamp} decides from {@code isTimestampRequired}, the requirement of the
     * node's consumer, then the operators of the node.
     */
    private void walk(LogicalPlan plan, boolean isTimestampRequired) throws SqlException {
        if (plan.isSharedProducer() || plan instanceof AggregatePlan producer && producer.getReaderCount() > 0) {
            if (walkedProducers.indexOf(plan) > -1) {
                return;
            }
            walkedProducers.add(plan);
        }
        switch (plan) {
            case ScanPlan scan -> planScan(scan, null, null, isTimestampRequired);
            // A client-side WAL UPDATE does not fuse its predicate, yet raises the bound errors WAL application raises.
            case FilterPlan filter when filter.getChild() instanceof ScanPlan scan && !scan.isSharedProducer() -> {
                planScan(scan, filter.getPredicate(), null, operatorPlanning.requiresInputTimestamp(filter, 0, isTimestampRequired));
                if (prunedTimestampIds.size() > 0) {
                    removePrunedFromSchema(filter.getOutput());
                }
                planSubqueries(scan);
            }
            case LatestByPlan latest -> walkLatestBy(latest, isTimestampRequired);
            case AggregatePlan aggregate -> walkAggregate(aggregate, isTimestampRequired);
            case DomainReadPlan read -> walk(read.getProducer(), false);
            case SharedReadPlan read -> walkSharedProducer(read.getTarget());
            case JoinPlan join -> walkJoin(join, isTimestampRequired);
            case WindowJoinPlan windowJoin -> walkWindowJoin(windowJoin, isTimestampRequired);
            case HorizonJoinPlan horizon -> walkHorizon(horizon, isTimestampRequired);
            case GuardedReadPlan read -> walkGuardedRead(read, isTimestampRequired);
            case SampleByPlan sample ->
                    walk(PlanToFactoryRules.sampleByBase(sample), operatorPlanning.requiresInputTimestamp(sample, 0, isTimestampRequired));
            default -> {
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    walk(plan.inputAt(i), operatorPlanning.requiresInputTimestamp(plan, i, isTimestampRequired));
                }
            }
        }
        if (prunedTimestampIds.size() > 0) {
            propagatePrunedTimestamps(plan);
        }
        planSubqueries(plan);
        operatorPlanning.planOperators(plan, isTimestampRequired);
    }

    private void addAllSchemaColumnIds(OutputSchema schema) {
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            nonFusedReadIds.add(schema.getColumnId(i));
        }
    }

    private void collectSharedProducerContext(LogicalPlan plan, boolean isTimestampRequired, boolean isJoinInput) {
        if (nonFusedVisited.indexOf(plan) >= 0) {
            return;
        }
        nonFusedVisited.add(plan);
        if (plan.isSharedProducer()) {
            sharedProducerContext.put(
                    plan,
                    (isTimestampRequired ? PRODUCER_TIMESTAMP_REQUIRED : 0) | (isJoinInput ? PRODUCER_JOIN_INPUT : 0)
            );
        }
        switch (plan) {
            case DomainReadPlan read -> collectSharedProducerContext(read.getProducer(), false, false);
            case SampleByPlan sample -> collectSharedProducerContext(
                    PlanToFactoryRules.sampleByBase(sample),
                    operatorPlanning.requiresInputTimestamp(sample, 0, isTimestampRequired),
                    isJoinInput
            );
            case LatestByPlan latest -> {
                if (LogicalPlans.latestByScan(latest) == null) {
                    collectSharedProducerContext(
                            PlanToFactoryRules.latestByBase(latest),
                            operatorPlanning.requiresInputTimestamp(latest, 0, isTimestampRequired),
                            isJoinInput
                    );
                }
            }
            case JoinPlan join -> {
                final ObjList<JoinInput> ordered = join.getOrderedInputs();
                for (int i = 0, n = ordered.size(); i < n; i++) {
                    final LogicalPlan input = ordered.getQuick(i).getInput();
                    if (input != null) {
                        collectSharedProducerContext(input, operatorPlanning.requiresInputTimestamp(join, i, isTimestampRequired), true);
                    }
                }
            }
            default -> {
                for (int i = 0, n = plan.inputCount(); i < n; i++) {
                    collectSharedProducerContext(plan.inputAt(i), operatorPlanning.requiresInputTimestamp(plan, i, isTimestampRequired), isJoinInput);
                }
            }
        }
    }

    private void walkSharedProducer(LogicalPlan target) throws SqlException {
        if (walkedProducers.indexOf(target) > -1) {
            return;
        }
        final int ctx = sharedProducerContext.get(target);
        final ScanPlan previousHorizonSlave = horizonSlaveScan;
        final boolean wasCapturing = isCapturing;
        final boolean wasJoinInput = isJoinInput;
        final WindowJoinStep savedStep = pendingStep;
        horizonSlaveScan = null;
        isCapturing = false;
        isJoinInput = ctx >= 0 && (ctx & PRODUCER_JOIN_INPUT) != 0;
        pendingStep = null;
        try {
            walk(target, ctx >= 0 && (ctx & PRODUCER_TIMESTAMP_REQUIRED) != 0);
        } finally {
            horizonSlaveScan = previousHorizonSlave;
            isCapturing = wasCapturing;
            isJoinInput = wasJoinInput;
            pendingStep = savedStep;
        }
    }

    private void collectNonFusedReads(LogicalPlan root) {
        if (nonFusedVisited.indexOf(root) >= 0) {
            return;
        }
        addAllSchemaColumnIds(root.getOutput());
        collectNonFusedReadsNode(root);
    }

    private void collectNonFusedReadsNode(LogicalPlan plan) {
        if (nonFusedVisited.indexOf(plan) >= 0) {
            return;
        }
        nonFusedVisited.add(plan);
        if (plan.isSharedProducer()) {
            addAllSchemaColumnIds(plan.getOutput());
        }
        switch (plan) {
            case FilterPlan filter when PlanToFactoryRules.isFusedFilter(filter) && filter.getChild() instanceof ScanPlan -> {
                // Fused scan filter predicates are inspected post-interval-absorption via scanReadsColumn().
                if (filter.getLimitCount() != null) {
                    filter.getLimitCount().walk(nonFusedExprVisitor);
                }
                if (filter.getPredicate() != null) {
                    // Still descend into subqueries referenced by interval/filter bounds so outer refs are recorded.
                    filter.getPredicate().walk(expr -> {
                        if (expr instanceof CursorExpression cursor && cursor.getPlan() != null) {
                            collectNonFusedReads(cursor.getPlan());
                        } else if (expr instanceof OuterColumnExpression outer) {
                            nonFusedReadIds.add(outer.getColumnId());
                        }
                        return TreeWalk.CONTINUE;
                    });
                }
            }
            case ScanPlan scan -> {
                final IntList orderIds = scan.getRequestedOrder().getColumnIds();
                for (int i = 0, n = orderIds.size(); i < n; i++) {
                    nonFusedReadIds.add(orderIds.getQuick(i));
                }
            }
            case DistinctPlan distinct -> {
                addAllSchemaColumnIds(distinct.getChild().getOutput());
                distinct.visitReads(nonFusedPlanVisitor);
            }
            case SetOperationPlan operation -> {
                addAllSchemaColumnIds(operation.getLeft().getOutput());
                addAllSchemaColumnIds(operation.getRight().getOutput());
                operation.visitReads(nonFusedPlanVisitor);
            }
            case GuardedReadPlan guarded -> {
                addAllSchemaColumnIds(guarded.getFiltered().getOutput());
                addAllSchemaColumnIds(guarded.getOpen().getOutput());
                guarded.visitReads(nonFusedPlanVisitor);
            }
            case SharedReadPlan read -> {
                addAllSchemaColumnIds(read.getOutput());
                nonFusedReadIds.addAll(read.getTargetColumnIds());
            }
            case SourceReadPlan read -> nonFusedReadIds.addAll(read.getTargetColumnIds());
            case DomainReadPlan read -> {
                addAllSchemaColumnIds(read.getProducer().getOutput());
                collectNonFusedReadsNode(read.getProducer());
            }
            default -> plan.visitReads(nonFusedPlanVisitor);
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectNonFusedReadsNode(plan.inputAt(i));
        }
    }

    private boolean expressionReadsColumn(@Nullable BoundExpression expr, int columnId) {
        if (expr == null) {
            return false;
        }
        searchedColumnId = columnId;
        return !expr.walk(columnFinder);
    }

    private void propagatePrunedTimestamps(LogicalPlan plan) {
        switch (plan) {
            case ForwardingPlan forwarding -> removePrunedFromSchema(forwarding.getOutput());
            case JoinPlan join -> {
                boolean isRemoved = false;
                final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(join);
                for (int i = 0, n = ordered.size(); i < n; i++) {
                    isRemoved |= removePrunedFromSchema(ordered.getQuick(i).getOutput());
                }
                isRemoved |= removePrunedFromSchema(join.getOutput());
                if (isRemoved) {
                    LogicalPlans.deriveJoinTimestamps(join);
                }
            }
            case HorizonJoinPlan horizon -> removePrunedFromSchema(horizon.getOutput());
            case WindowPlan window -> removePrunedFromSchema(window.getOutput());
            case WindowJoinPlan windowJoin -> {
                final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
                for (int i = 0, n = steps.size(); i < n; i++) {
                    final WindowJoinStep step = steps.getQuick(i);
                    removePrunedFromSchema(step.getMasterScope());
                    removePrunedFromSchema(step.getScope());
                }
                removePrunedFromSchema(windowJoin.getOutput());
            }
            default -> {
            }
        }
    }

    private boolean removePrunedFromSchema(OutputSchema schema) {
        boolean isRemoved = false;
        for (int i = schema.getColumnCount() - 1; i >= 0; i--) {
            if (prunedTimestampIds.contains(schema.getColumnId(i))) {
                schema.remove(i);
                isRemoved = true;
            }
        }
        return isRemoved;
    }

    private boolean scanReadsColumn(ScanPlan scan, int columnId) {
        if (scan.getIndexColumnId() == columnId) {
            return true;
        }
        final IntList orderIds = scan.getRequestedOrder().getColumnIds();
        if (orderIds.indexOf(columnId, 0, orderIds.size()) >= 0) {
            return true;
        }
        if (expressionReadsColumn(scan.getResidual(), columnId)
                || expressionReadsColumn(scan.getFrameResidual(), columnId)
                || expressionReadsColumn(scan.getWithin(), columnId)
                || expressionReadsColumn(scan.getKeyPattern(), columnId)
                || expressionReadsColumn(scan.getKeySubquery(), columnId)) {
            return true;
        }
        final ObjList<BoundExpression> indexKeys = scan.getIndexKeys();
        for (int i = 0, n = indexKeys.size(); i < n; i++) {
            if (expressionReadsColumn(indexKeys.getQuick(i), columnId)) {
                return true;
            }
        }
        final ObjList<BoundExpression> excludedKeys = scan.getExcludedKeys();
        for (int i = 0, n = excludedKeys.size(); i < n; i++) {
            if (expressionReadsColumn(excludedKeys.getQuick(i), columnId)) {
                return true;
            }
        }
        return false;
    }

    private boolean canPruneDeadTimestamp(ScanPlan scan, boolean isTimestampRequired, @Nullable BoundExpression extraResidual) {
        if (isTimestampRequired
                || scan.isUpdate()
                || scan.isSequencedUpdate()
                || scan.isSharedProducer()
                || scan.getTableToken().isLiveView()
                || scan.getIntervalScan() == ScanPlan.IntervalScan.NONE
                || scan.getIntervalScan() == ScanPlan.IntervalScan.STATIC && scan.getStaticIntervals().size() == 0) {
            return false;
        }
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath == null
                || accessPath == ScanPlan.AccessPath.EMPTY
                || accessPath == ScanPlan.AccessPath.UPDATE_STUB
                || accessPath == ScanPlan.AccessPath.POSTING_DISTINCT) {
            return false;
        }
        final int tsId = scan.getNativeTimestampColumnId();
        if (tsId < 0 || nonFusedReadIds.contains(tsId)) {
            return false;
        }
        final OutputSchema output = scan.getOutput();
        final int tsIdx = output.getColumnIndexById(tsId);
        return tsIdx >= 0 && !scanReadsColumn(scan, tsId) && !expressionReadsColumn(extraResidual, tsId);
    }

    private boolean isCoveringForScan(ScanPlan scan, int tableKeyIndex, boolean isTimestampRequired, @Nullable BoundExpression extraResidual) {
        if (!canPruneDeadTimestamp(scan, isTimestampRequired, extraResidual)) {
            return table.isCovering(tableKeyIndex, tableColumnIndexes);
        }
        final int tsIdx = scan.getOutput().getColumnIndexById(scan.getNativeTimestampColumnId());
        coveringColumnIndexes.clear();
        for (int i = 0, n = tableColumnIndexes.size(); i < n; i++) {
            if (i != tsIdx) {
                coveringColumnIndexes.add(tableColumnIndexes.getQuick(i));
            }
        }
        return table.isCovering(tableKeyIndex, coveringColumnIndexes);
    }

    /**
     * Prunes the designated timestamp column from {@code scan} when interval extraction fully absorbed
     * its predicate into partition/interval bounds and no residual, index, order, or downstream consumer
     * reads the column.
     */
    private void tryPruneDeadTimestamp(ScanPlan scan, boolean isTimestampRequired) {
        if (!canPruneDeadTimestamp(scan, isTimestampRequired, null)) {
            return;
        }
        final int tsId = scan.getNativeTimestampColumnId();
        final OutputSchema output = scan.getOutput();
        final int tsIdx = output.getColumnIndexById(tsId);
        scan.setNativeTimestampColumnName(output.getColumnName(tsIdx));
        output.remove(tsIdx);
        scan.getSourceColumnIndexes().removeIndex(tsIdx);
        prunedTimestampIds.add(tsId);
    }

    private void walkAggregate(AggregatePlan aggregate, boolean isTimestampRequired) throws SqlException {
        if (PlanToFactoryRules.horizonRead(aggregate) != null) {
            final HorizonJoinPlan horizon = (HorizonJoinPlan) aggregate.getChild();
            final boolean isHorizonTimestampRequired = operatorPlanning.requiresInputTimestamp(aggregate, 0, isTimestampRequired);
            walkHorizon(horizon, isHorizonTimestampRequired);
            planSubqueries(horizon);
            return;
        }
        if (!planPosting(aggregate)) {
            walk(aggregate.getChild(), operatorPlanning.requiresInputTimestamp(aggregate, 0, isTimestampRequired));
            return;
        }
        planScanSubqueries(aggregate.getChild(), LogicalPlans.postingDistinctScan(aggregate));
    }

    private void walkGuardedRead(GuardedReadPlan read, boolean isTimestampRequired) throws SqlException {
        final boolean wasCapturing = isCapturing;
        // An execution reads either input, so the intervals of neither bound the rows of the other.
        isCapturing = false;
        try {
            for (int i = 0, n = read.inputCount(); i < n; i++) {
                walk(read.inputAt(i), operatorPlanning.requiresInputTimestamp(read, i, isTimestampRequired));
            }
        } finally {
            isCapturing = wasCapturing;
        }
    }

    /**
     * Plans the slaves of the HORIZON JOIN before its master: whether the join reads its master's page frames in
     * parallel, which a sort of the master reads while it is planned, see {@link OperatorPlanning#planOperators},
     * depends on the time frames its slaves serve.
     */
    private void walkHorizon(HorizonJoinPlan horizon, boolean isTimestampRequired) throws SqlException {
        for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
            final LogicalPlan slave = horizon.getSlaves().getQuick(i).getInput();
            final FilterPlan filter = PlanToFactoryRules.temporalStolenFilter(slave);
            final ScanPlan previous = horizonSlaveScan;
            horizonSlaveScan = filter != null ? PlanToFactoryRules.fusedScan(filter) : null;
            try {
                walk(slave, operatorPlanning.requiresInputTimestamp(horizon, i + 1, isTimestampRequired));
            } finally {
                horizonSlaveScan = previous;
            }
        }
        walk(horizon.getMaster(), operatorPlanning.requiresInputTimestamp(horizon, 0, isTimestampRequired));
        if (prunedTimestampIds.size() > 0) {
            removePrunedFromSchema(horizon.getOutput());
        }
    }

    private void walkJoin(JoinPlan join, boolean isTimestampRequired) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final boolean wasCapturing = isCapturing;
        final boolean wasJoinInput = isJoinInput;
        isJoinInput = true;
        try {
            walk(ordered.getQuick(0).getInput(), operatorPlanning.requiresInputTimestamp(join, 0, isTimestampRequired));
            operatorPlanning.addGeneratedInput(ordered.getQuick(0));
            isCapturing = false;
            for (int i = 1, n = ordered.size(); i < n; i++) {
                final JoinInput step = ordered.getQuick(i);
                if (step.getInput() != null) {
                    walk(step.getInput(), operatorPlanning.requiresInputTimestamp(join, i, isTimestampRequired));
                    operatorPlanning.addGeneratedInput(step);
                }
            }
        } finally {
            isCapturing = wasCapturing;
            isJoinInput = wasJoinInput;
        }
    }

    private void walkLatestBy(LatestByPlan latest, boolean isTimestampRequired) throws SqlException {
        final LogicalPlan input = latest.getChild();
        final ScanPlan scan = LogicalPlans.latestByScan(latest);
        final boolean isInputTimestampRequired = operatorPlanning.requiresInputTimestamp(latest, 0, isTimestampRequired);
        if (scan != null) {
            planScan(scan, input instanceof FilterPlan filter ? filter.getPredicate() : null, latest, isInputTimestampRequired);
            planScanSubqueries(input, scan);
            return;
        }
        walk(PlanToFactoryRules.latestByBase(latest), isInputTimestampRequired);
    }

    private void walkWindowJoin(WindowJoinPlan windowJoin, boolean isTimestampRequired) throws SqlException {
        final boolean wasCapturing = isCapturing;
        final int level = ++captureLevel;
        if (capturedIntervals.size() == level) {
            capturedIntervals.add(new LongList());
        }
        capturedIntervals.getQuick(level).clear();
        capturedTypes.extendAndSet(level, MODEL_NONE);
        try {
            isCapturing = true;
            walk(windowJoin.getMaster(), operatorPlanning.requiresInputTimestamp(windowJoin, 0, isTimestampRequired));
            isCapturing = false;
            for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
                final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
                pendingStep = capturedTypes.getQuick(level) != MODEL_NONE && step.isTableSource() && !step.isDynamic() ? step : null;
                walk(step.getSlave(), operatorPlanning.requiresInputTimestamp(windowJoin, i + 1, isTimestampRequired));
                pendingStep = null;
            }
        } finally {
            captureLevel--;
            isCapturing = wasCapturing;
            pendingStep = null;
        }
    }

    /**
     * The sub-queries the last {@link #plan} planned, in the order it reached them.
     */
    ObjList<Subquery> getSubqueries() {
        return subqueries;
    }

    /**
     * Plans the access path of every scan of a plan the generator builds at {@code depth}, whose consumer requires
     * its designated timestamp when {@code isTimestampRequired}, and the operators over them, which keep the order of
     * the rows an UPDATE writes back, see {@link OperatorPlanning#readUpdateOrder}, and the timestamps the selections
     * under sorts keep, see {@link OperatorPlanning#settleSortInputTimestamps}; rejects what the generator cannot
     * build.
     */
    void plan(LogicalPlan root, int depth, boolean isTimestampRequired) throws SqlException {
        subqueries.clear();
        cursors.clear();
        walkedProducers.clear();
        sharedProducerContext.clear();
        nonFusedReadIds.clear();
        nonFusedVisited.clear();
        prunedTimestampIds.clear();
        captureLevel = -1;
        horizonSlaveScan = null;
        isCapturing = false;
        isJoinInput = false;
        pendingStep = null;
        this.depth = depth;
        operatorPlanning.clear();
        try {
            collectNonFusedReads(root);
            nonFusedVisited.clear();
            collectSharedProducerContext(root, isTimestampRequired, false);
            operatorPlanning.countSharedConsumers(root);
            walk(root, isTimestampRequired);
            operatorPlanning.readUpdateOrder(root);
            operatorPlanning.settleJoinSteps();
            operatorPlanning.settleSortInputTimestamps();
        } catch (Throwable th) {
            operatorPlanning.clear();
            throw th;
        }
    }
}
