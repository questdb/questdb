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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.RetainedRoom;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Rewrites bound expression trees into new descriptions over already-selected overloads: column remapping and
 * substitution, conjunction surgery and operand reshapes, never parsing SQL or building a function other than the
 * constants a call it describes reads to record its order facts, see
 * {@link MonotonicTimestampFunctionFactory#recordOrderFacts}. A call over text that a rewrite places in a TIMESTAMP or
 * DATE parameter records the conversion of the text the binder records for text it binds, see
 * {@link FunctionResolver#convertTemporalText}: a comparison records the conversion of any text it reads where the
 * binder binds it, so constant text a rewrite substitutes there reads as the literal it stands for, within that
 * conversion.
 */
public final class BoundExpressionRewriter implements Mutable {
    private static final int PROPAGATED_FLAGS = BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM
            | BoundExpression.NO_RANDOM_ACCESS | BoundExpression.NO_PARALLELISM;
    private final ObjList<BoundExpression> tmpArguments;
    private final MonotonicTimestampFunctionFactory.ConstantArguments constantArguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
    private final ObjectPool<ColumnExpression> columns;
    private final CairoConfiguration configuration;
    private final ColumnRemap columnRemap = new ColumnRemap();
    private final ObjectPool<ConstantExpression> constants;
    // the arguments the function of a call discards, see FunctionFactory.markDiscardedArguments()
    private final BitSet discardedArguments = new BitSet(BitSet.BITS_PER_WORD);
    private final ExpressionMap copies = new ExpressionMap() {
        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            return copyLeaf(leaf);
        }
    };
    private final FunctionFactoryCache functionFactoryCache;
    private final ObjectPool<FunctionExpression> functions;
    // the guarded filter probeGuardedFilter() describes anew on each call, outside the pool
    private final FunctionExpression guardedFilterProbe = new FunctionExpression();
    // Reads every column as the NULL of its type.
    private final ExpressionMap nullRow = new ExpressionMap() {
        @Override
        BoundExpression mapCall(FunctionExpression call, ObjList<BoundExpression> arguments) {
            return substituted(call, arguments);
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            return leaf instanceof ColumnExpression column ? constants.next().ofNullOfType(column.getDataType(), column.getPosition()) : copyLeaf(leaf);
        }
    };
    private final ObjectPool<OuterColumnExpression> outerColumns;
    private final ObjectPool<BindVariableExpression> parameters;
    private final ExpressionMap projectedOffsetUnwrap = new ExpressionMap() {
        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            return leaf;
        }

        @Override
        BoundExpression replaceCall(FunctionExpression call) {
            if (!call.isProjectedOffset()) {
                return null;
            }
            final BoundExpression timestamp = call.argumentAt(TimestampOffsetFunctionFactory.of(call).getOffsetTimestampIndex());
            return timestamp instanceof ColumnExpression ? timestamp : null;
        }
    };
    private final ProjectionRemap projectionRemap = new ProjectionRemap();
    private final ProjectionSubstitution projectionSubstitution = new ProjectionSubstitution();
    private final IntList tmpPositions;
    private final RemappedCopy remappedCopy = new RemappedCopy();
    private final ObjectPool<ObjList<BoundExpression>> rewriteArguments;
    private final RewrittenArguments rewrittenArguments = new RewrittenArguments();
    private final Substitution substitution = new Substitution();
    private final IntList substitutedColumnId = new IntList(1);
    private final ObjList<BoundExpression> substitutedValue = new ObjList<>(1);
    private final ObjectPool<TypeExpression> types;
    private final ExpressionVisitor foldedSubqueryCollector = this::collectFoldedSubquery;
    // the conjuncts other than the one removeConjunct() drops
    private final ConjunctTest otherConjuncts = this::isOtherConjunct;
    private final IntList inAllFoldedColumnIds = new IntList();
    private final RetainedRoom inAllFoldedColumnIdsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final IntList inAllRemapScratch = new IntList();
    private final RetainedRoom inAllRemapScratchRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final IntList retainedDroppedInAll = new IntList();
    private final RetainedRoom retainedDroppedInAllRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final ExpressionVisitor retainedDroppedInAllCollector = expression -> {
        final IntList cols = expression.getInAllFoldedColumns();
        if (cols != null && cols.size() > 0) {
            retainedDroppedInAll.addAll(cols);
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor inAllColumnCollector = this::collectInAllColumn;
    private final ExpressionVisitor inAllClearer = expression -> {
        expression.clearInAllFoldedColumns();
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor inAllFoldedColumnDetector = expression -> {
        if (expression.hasInAllFoldedColumns()) {
            isInAllFoldedColumnFound = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor inAllHarvester = expression -> {
        final int count = expression.getInAllFoldedColumnCount();
        if (count > 0) {
            for (int i = 0; i < count; i++) {
                inAllFoldedColumnIds.add(expression.getInAllFoldedColumn(i));
            }
            expression.clearInAllFoldedColumns();
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor inAllHarvestExpressionVisitor = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(inAllHarvester);
            return expression;
        }
    };
    private final PlanVisitor inAllClearPlanVisitor = this::clearUnselectedPlanInAllColumns;
    private final PlanVisitor inAllHarvestPlanVisitor = this::harvestPlanInAllColumns;
    private final ExpressionVisitor unretainedInAllExtractor = this::extractUnretainedInAllColumn;
    private final IntHashSet inAllIds = new IntHashSet();
    private final RetainedRoom inAllIdsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final IntHashSet matchedInAllIds = new IntHashSet();
    private final RetainedRoom matchedInAllIdsRoom = new RetainedRoom(OutputSchema.MAX_RETAINED_CAPACITY);
    private final ExpressionVisitor inAllExpressionVisitor = expression -> {
        final int columnId = referencedColumnId(expression);
        if (columnId > -1) {
            inAllIds.add(columnId);
        }
        final int count = expression.getInAllFoldedColumnCount();
        if (count > 0) {
            for (int i = 0; i < count; i++) {
                inAllIds.add(expression.getInAllFoldedColumn(i));
            }
            expression.clearInAllFoldedColumns();
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor inAllReadCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            inAllIds.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(inAllExpressionVisitor);
            return expression;
        }
    };
    private @Nullable ConstantExpression extractedInAllCarrier;
    private int extractedInAllCarrierPosition;
    private BoundExpression foldedSubqueryTarget;
    private @Nullable IntHashSet harvestLiveColumnIds;
    private BoundExpression inAllFoldedColumnTarget;
    private boolean isInAllFoldedColumnFound;
    private @Nullable ColumnIdPredicate retainedInAllColumnTest;
    // Records expression sub-queries dropped by false-conjunction folds onto the resulting ConstantExpression during a
    // view definition compile so surviving WHERE clauses lend their columns while pruned expressions still drop them.
    // clear() leaves this unchanged; the caller that sets it resets it.
    private boolean isPreservingViewSubqueries;
    private boolean isReplacementPlaced;
    private BoundExpression removedConjunct;

    /**
     * The flags of the conjunction of the two expressions, see {@link #combineConjunction}.
     */
    public static int conjunctionFlags(BoundExpression left, BoundExpression right) {
        final int leftFlags = left.getFunctionFlags();
        final int rightFlags = right.getFunctionFlags();
        int flags = leftFlags & rightFlags & BoundExpression.CONSTANT;
        flags |= (leftFlags | rightFlags) & PROPAGATED_FLAGS;
        flags |= leftFlags & rightFlags & BoundExpression.STABLE_WITHIN_EXECUTION;
        if ((leftFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && (rightFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0
                && ((leftFlags | rightFlags) & BoundExpression.RUNTIME_CONSTANT) != 0) {
            flags |= BoundExpression.RUNTIME_CONSTANT;
        }
        return flags;
    }

    public static ColumnExpression projectionColumn(ProjectPlan projection, int columnId, int type) {
        final int index = projection.getOutput().getColumnIndexById(columnId);
        if (index < 0 || !(projection.getExpressions().getQuick(index) instanceof ColumnExpression column)
                || column.getDataType() != type) {
            throw new IllegalArgumentException("column-only projection with unchanged types required");
        }
        return column;
    }

    /**
     * Allocates descriptions from the expression pools of {@code planNodes}, which their owner empties; the temporary
     * lists are borrowed for single calls only.
     */
    public BoundExpressionRewriter(
            CairoConfiguration configuration,
            FunctionFactoryCache functionFactoryCache,
            PlanNodePools planNodes,
            ObjList<BoundExpression> tmpArguments,
            IntList tmpPositions
    ) {
        this.configuration = configuration;
        this.functionFactoryCache = functionFactoryCache;
        this.rewriteArguments = new ObjectPool<>(ObjList::new, 8, planNodes.minRetainedExpressions);
        this.columns = planNodes.columns;
        this.constants = planNodes.constants;
        this.functions = planNodes.functions;
        this.outerColumns = planNodes.outerColumns;
        this.parameters = planNodes.parameters;
        this.types = planNodes.types;
        this.tmpArguments = tmpArguments;
        this.tmpPositions = tmpPositions;
    }

    @Override
    public void clear() {
        reset();
        rewriteArguments.clear();
        inAllFoldedColumnIdsRoom.clearAndTrim(inAllFoldedColumnIds);
        inAllRemapScratchRoom.clearAndTrim(inAllRemapScratch);
        retainedDroppedInAllRoom.clearAndTrim(retainedDroppedInAll);
        inAllIdsRoom.clearAndTrim(inAllIds);
        matchedInAllIdsRoom.clearAndTrim(matchedInAllIds);
    }

    /**
     * Copies {@code IN ALL}-folded column ids attached to {@code source} onto {@code target}, remapping any id that
     * {@code projection} produces through {@code projection}'s expression for that output.
     */
    public void copyRemappedInAllColumns(BoundExpression source, ProjectPlan projection, BoundExpression target) {
        if (!source.hasInAllFoldedColumns()) {
            return;
        }
        projectionRemap.of(projection, true);
        try {
            projectionRemap.copyRemappedInAllColumns(source, target);
        } finally {
            projectionRemap.of(null, false);
        }
    }

    /**
     * Walks {@code expression}, moving the {@code IN ALL}-folded columns of any node that contains a column id failing
     * {@code isRetained} onto {@code extractedCarrier} (allocated lazily at {@code carrierPosition}) and clearing them
     * from that node. Returns the resulting carrier, or {@code null} when nothing was extracted.
     */
    public @Nullable ConstantExpression extractUnretainedInAllColumns(
            BoundExpression expression,
            ColumnIdPredicate isRetained,
            @Nullable ConstantExpression extractedCarrier,
            int carrierPosition
    ) {
        retainedInAllColumnTest = isRetained;
        extractedInAllCarrier = extractedCarrier;
        extractedInAllCarrierPosition = carrierPosition;
        try {
            expression.walk(unretainedInAllExtractor);
            return extractedInAllCarrier;
        } finally {
            retainedInAllColumnTest = null;
            extractedInAllCarrier = null;
        }
    }

    @TestOnly
    public int getInAllFoldedColumnIdsCapacity() {
        return inAllFoldedColumnIds.capacity();
    }

    public boolean hasAnyInAllFoldedColumns(BoundExpression expression) {
        isInAllFoldedColumnFound = false;
        expression.walk(inAllFoldedColumnDetector);
        return isInAllFoldedColumnFound;
    }

    /**
     * Harvests {@code IN ALL}-folded column ids attached to surviving expressions in {@code plan} and marks every
     * pending id on the scans of {@code plan}. Column ids that do not belong to any node in {@code plan} (outer-scope
     * references harvested inside a correlated sub-query) remain queued for the enclosing query level.
     */
    public void harvestAndMarkInAllColumns(LogicalPlan plan) {
        harvestAndMarkInAllColumns(plan, null);
    }

    /**
     * As {@link #harvestAndMarkInAllColumns(LogicalPlan)}, but when {@code liveColumnIds} is non-null, harvests only
     * from expressions belonging to live outputs (skipping unselected projections, windows, aggregates, and fills that
     * column pruning is about to drop) while clearing their folded column lists.
     */
    public void harvestAndMarkInAllColumns(LogicalPlan plan, @Nullable IntHashSet liveColumnIds) {
        if (isPreservingViewSubqueries) {
            harvestLiveColumnIds = liveColumnIds;
            try {
                plan.walkTopDown(inAllHarvestPlanVisitor);
            } finally {
                harvestLiveColumnIds = null;
            }
        }
        final int count = inAllFoldedColumnIds.size();
        if (count > 0) {
            inAllIds.clear();
            for (int i = 0; i < count; i++) {
                inAllIds.add(inAllFoldedColumnIds.getQuick(i));
            }
            matchedInAllIds.clear();
            markInAllReads(plan);
            inAllFoldedColumnIds.clear();
            for (int i = 0, n = inAllIds.size(); i < n; i++) {
                final int id = inAllIds.get(i);
                if (!matchedInAllIds.contains(id)) {
                    inAllFoldedColumnIds.add(id);
                }
            }
        }
        if (isPreservingViewSubqueries && liveColumnIds != null) {
            harvestLiveColumnIds = liveColumnIds;
            try {
                plan.walkTopDown(inAllClearPlanVisitor);
            } finally {
                harvestLiveColumnIds = null;
            }
        }
    }

    /**
     * Combines independently bound conjuncts without constructing executable
     * children again. Their preparations remain separately owned until generation. One AND holds the conjuncts of both
     * sides, see {@link FunctionExpression#ofConjunction}.
     */
    public BoundExpression combineConjunction(BoundExpression left, BoundExpression right, int position) throws SqlException {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        final int leftType = left.getDataType();
        final int rightType = right.getDataType();
        if (leftType != ColumnType.BOOLEAN && leftType != ColumnType.NULL
                || rightType != ColumnType.BOOLEAN && rightType != ColumnType.NULL) {
            // Intentionally check leftType != BOOLEAN (not != NULL) to match FunctionResolver and
            // legacy FunctionParser's AND(BOOLEAN, BOOLEAN) overload error reporting, which reports
            // argument 0 (NULL) when argument 1 is non-boolean (e.g. NULL AND 1).
            final BoundExpression invalid = leftType != ColumnType.BOOLEAN ? left : right;
            throw SqlException.$(invalid.getPosition(), "expression type mismatch, expected: BOOLEAN, actual: ")
                    .put(ColumnType.nameOf(invalid.getDataType()));
        }
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList("and");
        if (overloads != null) {
            for (int i = 0, n = overloads.size(); i < n; i++) {
                final FunctionFactoryDescriptor overload = overloads.getQuick(i);
                if (overload.getSigArgCount() == 2
                        && overload.getArgTypeWithFlags(0) == ColumnType.BOOLEAN
                        && overload.getArgTypeWithFlags(1) == ColumnType.BOOLEAN) {
                    // Preserve registry priority: an override must be reviewed,
                    // never silently skipped in favour of the built-in factory.
                    if (!overload.isAnd()) {
                        throw new IllegalStateException("AND is not bound to the built-in factory");
                    }
                    return conjunction(overload, left, right, position);
                }
            }
        }
        throw new IllegalStateException("AND is not registered");
    }

    /**
     * The filter combined with constant conjuncts: a constant false replaces the filter as a literal, a constant true
     * drops out.
     */
    public BoundExpression combineConstantFilter(BoundExpression filter, BoundExpression constantFilter, int position) throws SqlException {
        if (constantFilter instanceof ConstantExpression constant) {
            if (constant.getLongValue() == 0) {
                final boolean isInAll = constant.isInAllFolded()
                        && !(filter instanceof ConstantExpression filterConst
                        && filterConst.getLongValue() == 0
                        && !filterConst.isInAllFolded());
                final boolean isCollectingInAll = isPreservingViewSubqueries && isInAll && filter != null;
                final RequirementFact fact = firstAdministrative(filter, constant);
                final boolean hasSubqueries = hasTrackedSubqueries(filter) || hasTrackedSubqueries(constant);
                if (!hasSubqueries && !isCollectingInAll && isInAll == constant.isInAllFolded()
                        && (isInAll || !constant.hasInAllFoldedColumns())
                        && (fact == null || fact == constant.getAdministrativeFact())) {
                    return constant.markLiteral();
                }
                if (isCollectingInAll && !hasSubqueries
                        && constant.isInAllFolded()
                        && constant.getDataType() == ColumnType.BOOLEAN
                        && (fact == null || fact == constant.getAdministrativeFact())) {
                    if (filter instanceof ConstantExpression filterConst
                            && filterConst.getLongValue() == 0
                            && filterConst.isInAllFolded()
                            && filterConst.getDataType() == ColumnType.BOOLEAN
                            && (fact == null || fact == filterConst.getAdministrativeFact())
                            && filterConst.getInAllFoldedColumnCount() >= constant.getInAllFoldedColumnCount()) {
                        collectInAllColumnsOnto(filterConst, constant);
                        return filterConst.markLiteral();
                    }
                    collectInAllColumnsOnto(constant, filter);
                    return constant.markLiteral();
                }
                final ConstantExpression result = constants.next()
                        .ofBoolean(false, constant.getPosition())
                        .markLiteral()
                        .withAdministrativeFact(fact);
                if (isInAll) {
                    result.markInAllFolded();
                    if (isPreservingViewSubqueries) {
                        collectInAllColumnsOnto(result, filter);
                        collectInAllColumnsOnto(result, constant);
                    }
                }
                if (hasSubqueries) {
                    collectSubqueriesOnto(result, filter);
                    collectSubqueriesOnto(result, constant);
                }
                return result;
            }
            if (constant.getAdministrativeFact() == null) {
                if (!constant.hasFoldedSubqueries() && !constant.hasInAllFoldedColumns()) {
                    return filter;
                }
                if (filter == null) {
                    return constant;
                }
                if (filter instanceof ConstantExpression filterConst
                        && filterConst.getLongValue() == 0
                        && !filterConst.isInAllFolded()) {
                    if (!constant.hasFoldedSubqueries()) {
                        return filter;
                    }
                    final BoundExpression result = copy(filter);
                    result.copyFoldedSubqueriesFrom(constant);
                    return result;
                }
                final BoundExpression result = copy(filter);
                result.copyFoldedSubqueriesFrom(constant);
                result.copyInAllFoldedColumnsFrom(constant);
                return result;
            }
        }
        return combineConjunction(filter, constantFilter, position);
    }

    public FunctionExpression commuteEquality(FunctionExpression original) throws SqlException {
        final FunctionFactoryDescriptor overload = original.getOverload().getCommutedEquality();
        if (original.getArgumentCount() != 2 || overload == null) {
            throw new IllegalArgumentException("registered binary equality required");
        }
        tmpArguments.clear();
        tmpPositions.clear();
        try {
            tmpArguments.add(original.argumentAt(1));
            tmpArguments.add(original.argumentAt(0));
            tmpPositions.add(original.getArgumentPosition(1));
            tmpPositions.add(original.getArgumentPosition(0));
            return describeCall(overload, original.getDataType(), original.getFunctionFlags(), original.getPosition());
        } finally {
            tmpArguments.clear();
            tmpPositions.clear();
        }
    }

    /**
     * Copies the expression into fresh descriptions that read the same columns, leaving its preparation with the
     * original; a sub-query cursor stays shared.
     */
    public BoundExpression copy(BoundExpression expression) {
        return map(expression, copies, true);
    }

    /**
     * Copies an expression through a projection of plain columns into fresh descriptions, leaving its preparation
     * with the original.
     */
    public BoundExpression copyRemappedColumns(BoundExpression expression, ProjectPlan projection) {
        return map(expression, projectionRemap.of(projection, false), true);
    }

    /**
     * Copies an expression into fresh descriptions that read each column under the id the map holds for it, leaving
     * its preparation with the original. The map holds every column the expression reads.
     */
    public BoundExpression copyRemappedColumns(BoundExpression expression, IntIntHashMap columnIds) {
        return map(expression, remappedCopy.of(columnIds), true);
    }

    /**
     * Describes the argument-free window function {@code name}, such as {@code row_number}, with the function flags
     * the function it builds has, without preparing it; the generator builds windows under their final window context.
     */
    public FunctionExpression describeWindowCall(CharSequence name, int flags, int position) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList(name);
        for (int i = 0, n = overloads == null ? 0 : overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = overloads.getQuick(i);
            if (overload.getSigArgCount() == 0 && overload.getFactory().isWindow()) {
                tmpArguments.clear();
                tmpPositions.clear();
                return describeCall(overload, ColumnType.LONG, flags, position);
            }
        }
        throw new IllegalStateException("window function is not registered");
    }

    /**
     * Returns an OR of key equalities, see {@link LogicalPlans#isKeyEqualityOr}, as {@code column IN (keys)} bound to
     * the SYMBOL overload, or null when none is registered.
     */
    public FunctionExpression keyEqualityOrToIn(FunctionExpression or, int columnId) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList("in");
        if (overloads == null) {
            return null;
        }
        for (int i = 0, n = overloads.size(); i < n; i++) {
            final FunctionFactoryDescriptor overload = overloads.getQuick(i);
            if (overload.getSigArgCount() == 2
                    && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(0)) == ColumnType.SYMBOL
                    && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(1)) == ColumnType.VAR_ARG) {
                tmpArguments.clear();
                tmpPositions.clear();
                try {
                    tmpArguments.add(null);
                    tmpPositions.add(0);
                    collectKeyEqualities(or, columnId);
                    return describeCall(overload, ColumnType.BOOLEAN, or.getFunctionFlags(), or.getPosition());
                } finally {
                    tmpArguments.clear();
                    tmpPositions.clear();
                }
            }
        }
        return null;
    }

    /**
     * Copies the expression with the value itself at the first reference to the column, so its preparation is
     * adopted there, and its own copy at every further reference; preparations of rewritten calls stay with the
     * original. Rejects the statement, at the value, when the move nests the value deeper than the limit, see
     * {@link #checkDepth}: for a rewrite the planner cannot decline.
     */
    public BoundExpression moveToColumnChecked(BoundExpression expression, int columnId, BoundExpression value) throws SqlException {
        isReplacementPlaced = false;
        return checkDepth(expression, substituteColumn0(expression, columnId, value), value.getPosition());
    }

    public BoundExpression newBooleanConstant(boolean value, int position) {
        return constants.next().ofBoolean(value, position);
    }

    /**
     * The NULL of the type, as a constant, see {@link ConstantExpression#ofNullOfType}.
     */
    public BoundExpression newNullConstant(int type, int position) {
        return constants.next().ofNullOfType(type, position);
    }

    public BoundExpression newFalseConstant(int position) {
        return constants.next().ofBoolean(false, position);
    }

    /**
     * The conjunction that evaluates {@code right} also where {@code left} is false, see {@link EagerAndFunctionFactory};
     * {@code right} when {@code left} is null. One call holds the conjuncts of both sides, as
     * {@link #combineConjunction} joins them.
     */
    public BoundExpression newEagerConjunction(BoundExpression left, BoundExpression right) {
        return left == null ? right : functions.next().ofConjunction(EagerAndFunctionFactory.DESCRIPTOR, left, right,
                conjunctionFlags(left, right), right.getPosition());
    }

    /**
     * The filter that applies in the executions {@code guard}, which reads no column, is false in, see
     * {@link GuardedFilterFunctionFactory}.
     */
    public FunctionExpression newGuardedFilter(BoundExpression guard, BoundExpression filter) {
        return describeBooleanCall(GuardedFilterFunctionFactory.DESCRIPTOR, guard, filter);
    }

    /**
     * An {@code IN ALL}-folded {@code TRUE} constant carrying the folded column ids attached to {@code source}.
     */
    public ConstantExpression newInAllCarrier(BoundExpression source) {
        final ConstantExpression carrier = constants.next()
                .ofBoolean(true, source.getPosition())
                .markInAllFolded();
        carrier.copyInAllFoldedColumnsFrom(source);
        return carrier;
    }

    /**
     * An empty {@code IN ALL}-folded {@code TRUE} constant carrier at {@code position}.
     */
    public ConstantExpression newInAllCarrier(int position) {
        return constants.next().ofBoolean(true, position).markInAllFolded();
    }

    /**
     * A copy of the expression over the row whose every column is NULL, as the row a join NULL-extends: each column read as the
     * value a NULL record holds for its type, see {@link ConstantExpression#ofNullOfType}.
     */
    public BoundExpression overNullRow(BoundExpression expression) {
        return map(expression, nullRow, true);
    }

    /**
     * The call over its arguments over the NULL row, which the caller rewrote, see {@link #overNullRow(BoundExpression)},
     * with the flags those arguments give it, see {@link #substitutedFlags}. One AND holds the conjuncts of the ANDs
     * among its arguments, as {@link #combineConjunction} joins them, so that equal guards compare equal however the
     * query grouped their conjuncts. No argument of an AND is a constant.
     */
    public FunctionExpression overNullRow(FunctionExpression call, ObjList<BoundExpression> arguments) {
        return call.isAnd() ? (FunctionExpression) replaceConjuncts(call, arguments) : substituted(call, arguments);
    }

    /**
     * Copies any {@code IN ALL}-folded column ids attached to discarded {@code AND} wrapper nodes of {@code source}
     * onto {@code target} during a view definition compile, unless {@code target} is an unconditional {@code FALSE}.
     */
    public BoundExpression preserveAndInAllFoldedColumns(@Nullable BoundExpression source, @Nullable BoundExpression target) {
        if (!isPreservingViewSubqueries || source == null || target == null
                || target instanceof ConstantExpression constant && constant.getLongValue() == 0 && !constant.isInAllFolded()
                || !hasAndInAllFoldedColumns(source)) {
            return target;
        }
        final BoundExpression result = copy(target);
        collectAndInAllFoldedColumns(source, result);
        return result;
    }

    /**
     * The guarded filter {@link #newGuardedFilter} describes over the guard and the filter, described into one probe
     * that the rewriter keeps outside the pool and describes anew on each call: the caller reads it before the next call
     * and never places it in a plan.
     */
    public FunctionExpression probeGuardedFilter(BoundExpression guard, BoundExpression filter) {
        guardedFilterProbe.clear();
        return describeBooleanCall(guardedFilterProbe, GuardedFilterFunctionFactory.DESCRIPTOR, guard, filter);
    }

    /**
     * Moves an expression through a projection of plain columns. Descriptions are
     * copied; an unadopted preparation follows the replacement and only its private
     * leaves change IDs. Call only when replacing the old expression occurrence.
     */
    public BoundExpression remapColumns(BoundExpression expression, ProjectPlan projection) {
        return map(expression, projectionRemap.of(projection, true), false);
    }

    /**
     * Returns the expression with each column and outer column the map holds read under its mapped id, as a
     * column. Unchanged sub-expressions are shared.
     */
    public BoundExpression remapColumns(BoundExpression expression, IntIntHashMap columnIds) {
        return map(expression, columnRemap.of(columnIds), false);
    }

    /**
     * Drops the conjunct with the given identity from the AND tree, or returns null when the
     * predicate is that conjunct.
     */
    public BoundExpression removeConjunct(BoundExpression predicate, BoundExpression conjunct) throws SqlException {
        removedConjunct = conjunct;
        try {
            return retainConjuncts(predicate, otherConjuncts);
        } finally {
            removedConjunct = null;
        }
    }

    /**
     * The conjunction of what a rewrite left of the conjuncts that {@link LogicalPlans#collectConjuncts} lists for the
     * AND {@code original}, a null element for each it dropped, at the position of the original and with the sub-queries
     * and {@code IN ALL}-folded columns folded into it; null when nothing is left. The caller keeps the list.
     */
    public BoundExpression replaceConjuncts(FunctionExpression original, ObjList<BoundExpression> conjuncts) {
        assert original.isAnd();
        BoundExpression conjunction = null;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            conjunction = conjunction(original.getOverload(), conjunction, conjuncts.getQuick(i), original.getPosition());
        }
        if (conjunction != null) {
            final boolean copySubqueries = hasFoldedSubqueriesOfAnds(original);
            final boolean copyInAll = !(conjunction instanceof ConstantExpression c && c.getLongValue() == 0 && !c.isInAllFolded())
                    && hasAndInAllFoldedColumns(original);
            if (copySubqueries || copyInAll) {
                if (conjuncts.indexOf(conjunction) > -1) {
                    conjunction = copy(conjunction);
                }
                if (copySubqueries) {
                    copyFoldedSubqueriesOfAnds(original, conjunction);
                }
                if (copyInAll) {
                    collectAndInAllFoldedColumns(original, conjunction);
                }
            }
        }
        return conjunction;
    }

    /**
     * Resets transient rewrite state between expressions of a statement without advancing retention windows.
     */
    public void reset() {
        rewriteArguments.rewind(0);
        columnRemap.of(null);
        projectionRemap.of(null, false);
        projectionSubstitution.of(null);
        remappedCopy.of(null);
        rewrittenArguments.of(null, null, false);
        substitution.of(null, null);
        substitutedColumnId.clear();
        substitutedValue.clear();
        inAllFoldedColumnIds.clear();
        inAllRemapScratch.clear();
        retainedDroppedInAll.clear();
        inAllIds.clear();
        matchedInAllIds.clear();
        foldedSubqueryTarget = null;
        inAllFoldedColumnTarget = null;
        guardedFilterProbe.clear();
        isReplacementPlaced = false;
        removedConjunct = null;
    }

    /**
     * Returns the conjuncts of the AND tree that pass the test, in their order: the predicate itself when every
     * conjunct passes, null when none does or the predicate is null. The test sees each conjunct once, left to right.
     */
    public BoundExpression retainConjuncts(BoundExpression predicate, ConjunctTest test) throws SqlException {
        if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
            return predicate == null || test.test(predicate) ? predicate : null;
        }
        final int mark = rewriteArguments.getPos();
        try {
            final ObjList<BoundExpression> retained = rewriteArguments.next();
            LogicalPlans.collectConjuncts(call, retained);
            boolean isChanged = false;
            for (int i = 0, n = retained.size(); i < n; i++) {
                if (!test.test(retained.getQuick(i))) {
                    retained.setQuick(i, null);
                    isChanged = true;
                }
            }
            return isChanged ? replaceConjuncts(call, retained) : call;
        } finally {
            rewriteArguments.rewind(mark);
        }
    }

    /**
     * As {@link #retainConjuncts}, but during a view definition compile preserves any {@code IN ALL}-folded column
     * dependencies attached to dropped conjuncts onto the surviving predicate (or onto an {@code IN ALL}-folded
     * {@code TRUE} constant when no conjunct survives).
     */
    public BoundExpression retainConjunctsPreservingInAll(BoundExpression predicate, ConjunctTest test) throws SqlException {
        if (!isPreservingViewSubqueries || predicate == null) {
            return retainConjuncts(predicate, test);
        }
        final int base = retainedDroppedInAll.size();
        try {
            final BoundExpression retained = retainConjunctsPreservingInAll0(predicate, test);
            if (retainedDroppedInAll.size() == base) {
                return retained;
            }
            if (retained == null) {
                final ConstantExpression carrier = constants.next()
                        .ofBoolean(true, predicate.getPosition())
                        .markInAllFolded();
                for (int i = base, n = retainedDroppedInAll.size(); i < n; i++) {
                    carrier.addInAllFoldedColumn(retainedDroppedInAll.getQuick(i));
                }
                return carrier;
            }
            if (retained instanceof ConstantExpression c && c.getLongValue() == 0 && !c.isInAllFolded()) {
                return retained;
            }
            final BoundExpression target = copy(retained);
            for (int i = base, n = retainedDroppedInAll.size(); i < n; i++) {
                target.addInAllFoldedColumn(retainedDroppedInAll.getQuick(i));
            }
            return target;
        } finally {
            retainedDroppedInAll.setPos(base);
        }
    }

    /**
     * Whether the rewrite of {@code original} into {@code rewritten} nests the expression deeper than
     * {@code cairo.sql.expression.max.depth} and deeper than the original: substituting expressions for columns adds
     * their depth to the depth of the columns. The parser holds every expression it builds to the limit, so that the
     * recursive walkers of an expression stay within the thread stack; the planner declines such a rewrite, or rejects
     * the statement where it cannot, see {@link #checkDepth}, so that no rewrite takes an expression past it either.
     */
    public boolean isDeepened(BoundExpression original, BoundExpression rewritten) {
        final int maxDepth = configuration.getSqlExpressionMaxDepth();
        // counts far enough past the limit to tell an original already past it from a rewrite that deepens it
        final int cap = maxDepth > Integer.MAX_VALUE / 2 ? Integer.MAX_VALUE - 1 : 2 * maxDepth;
        final int depth = BoundExpression.depth(rewritten, cap);
        return depth > maxDepth && depth > BoundExpression.depth(original, cap);
    }

    /**
     * Copies the expression with every reference to the column replaced by its own copy of the replacement, which
     * stays untouched; preparations stay with the original. Rejects the statement when the substitution deepens the
     * expression past the limit, see {@link #checkDepth}: for a rewrite the planner cannot decline.
     */
    public BoundExpression substituteColumnChecked(BoundExpression expression, int columnId, BoundExpression replacement) throws SqlException {
        isReplacementPlaced = true;
        return checkDepth(expression, substituteColumn0(expression, columnId, replacement), expression.getPosition());
    }

    /**
     * Substitutes as {@link #substituteColumns} does, and rejects the statement when the substitution deepens the
     * expression past the limit, see {@link #checkDepth}: for a rewrite the planner cannot decline.
     */
    public BoundExpression substituteColumnsChecked(BoundExpression expression, IntList columnIds, ObjList<BoundExpression> replacements)
            throws SqlException {
        return checkDepth(expression, substituteColumns(expression, columnIds, replacements), expression.getPosition());
    }

    /**
     * Substitutes as {@link #substituteColumns} does; null, for the caller to decline the rewrite, when the
     * substitution deepens the expression past the limit, see {@link #isDeepened}.
     */
    public @Nullable BoundExpression trySubstituteColumns(BoundExpression expression, IntList columnIds, ObjList<BoundExpression> replacements) {
        final BoundExpression substituted = substituteColumns(expression, columnIds, replacements);
        return isDeepened(expression, substituted) ? null : substituted;
    }

    /**
     * Substitutes as {@link #substituteProjection} does; null, for the caller to decline the rewrite, when the
     * substitution deepens the expression past the limit, see {@link #isDeepened}.
     */
    public @Nullable BoundExpression trySubstituteProjection(BoundExpression expression, ProjectPlan projection) {
        final BoundExpression substituted = substituteProjection(expression, projection);
        return isDeepened(expression, substituted) ? null : substituted;
    }

    public boolean isPreservingViewSubqueries() {
        return isPreservingViewSubqueries;
    }

    public void setPreservingViewSubqueries(boolean preservingViewSubqueries) {
        this.isPreservingViewSubqueries = preservingViewSubqueries;
    }

    /**
     * Splits the AND tree in one walk, seeing each conjunct once, left to right: leaves the conjuncts that pass the
     * test as the matched side of {@code split} and those that fail as its remainder, each side as
     * {@link #retainConjuncts} builds it. The test must not split.
     */
    public void splitConjuncts(BoundExpression predicate, ConjunctTest test, ConjunctSplit split) throws SqlException {
        if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
            final boolean isMatched = predicate == null || test.test(predicate);
            split.matched = isMatched ? predicate : null;
            split.remainder = isMatched ? null : predicate;
            return;
        }
        final int mark = rewriteArguments.getPos();
        try {
            final ObjList<BoundExpression> matched = rewriteArguments.next();
            final ObjList<BoundExpression> remainder = rewriteArguments.next();
            LogicalPlans.collectConjuncts(call, matched);
            final int count = matched.size();
            int matchedCount = 0;
            for (int i = 0; i < count; i++) {
                final BoundExpression conjunct = matched.getQuick(i);
                if (test.test(conjunct)) {
                    remainder.add(null);
                    matchedCount++;
                } else {
                    remainder.add(conjunct);
                    matched.setQuick(i, null);
                }
            }
            split.matched = matchedCount == count ? call : replaceConjuncts(call, matched);
            split.remainder = matchedCount == 0 ? call : replaceConjuncts(call, remainder);
        } finally {
            rewriteArguments.rewind(mark);
        }
    }

    /**
     * Replaces each column with the expression the projection computes for it: an input column or
     * a timestamp offset. Each reference reads its own copy of the projected expression, so the projection keeps
     * its own preparation.
     */
    public BoundExpression substituteProjection(BoundExpression expression, ProjectPlan projection) {
        return map(expression, projectionSubstitution.of(projection), true);
    }

    /**
     * Removes the innermost projected timestamp offset, the one over the timestamp column.
     */
    public BoundExpression unwrapProjectedOffsets(BoundExpression expression) {
        return map(expression, projectedOffsetUnwrap, true);
    }

    /**
     * Adds the sub-queries folded into the ANDs of the conjunction to those of {@code target}, which holds the conjuncts
     * without the ANDs.
     */
    private static void copyFoldedSubqueriesOfAnds(FunctionExpression and, BoundExpression target) {
        target.copyFoldedSubqueriesFrom(and);
        for (int i = 0, n = and.getArgumentCount(); i < n; i++) {
            if (and.argumentAt(i) instanceof FunctionExpression nested && nested.isAnd()) {
                copyFoldedSubqueriesOfAnds(nested, target);
            }
        }
    }

    private static @Nullable RequirementFact firstAdministrative(BoundExpression left, BoundExpression right) {
        final RequirementFact fact = RequirementFact.firstAdministrative(right);
        return fact != null ? fact : RequirementFact.firstAdministrative(left);
    }

    private static boolean hasFoldedSubqueriesOfAnds(FunctionExpression and) {
        if (and.hasFoldedSubqueries()) {
            return true;
        }
        for (int i = 0, n = and.getArgumentCount(); i < n; i++) {
            if (and.argumentAt(i) instanceof FunctionExpression nested && nested.isAnd() && hasFoldedSubqueriesOfAnds(nested)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the constness of a call whose arguments a substitution rewrote is the one its factory declares over them,
     * see {@link #substitutedFlags}: a scalar call one of whose arguments the substitution made constant or runtime
     * constant, or no longer so.
     */
    private static boolean isConstnessDeclared(FunctionExpression call, ObjList<BoundExpression> arguments) {
        if (call.isAggregate()) {
            return false;
        }
        final int constness = BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT;
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (((arguments.getQuick(i).getFunctionFlags() ^ call.argumentAt(i).getFunctionFlags()) & constness) != 0) {
                return true;
            }
        }
        return false;
    }

    private static int referencedColumnId(BoundExpression expression) {
        return switch (expression) {
            case ColumnExpression column -> column.getColumnId();
            case OuterColumnExpression outer -> outer.getColumnId();
            default -> -1;
        };
    }

    /**
     * The flags of a call whose arguments a substitution rewrote: the call keeps its own flags, gains the propagated
     * flags the substitution added to an argument, and stays stable only while every argument is. A flag an argument
     * already had adds nothing, since the function has reported it or holds the argument outside its argument tree, as
     * a SYMBOL IN holds its bind variables.
     * <p>
     * A substitution that changes whether an argument is constant or runtime constant changes the constness of a scalar
     * call as its factory declares it follows from its arguments, see {@link FunctionFactory#getConstness}: a call that
     * follows its arguments and then reads only constants is constant, as a constant in place of the last column the call
     * reads makes it. A call whose arguments keep their constness, a call without arguments included, keeps the
     * constness its function reported, and so does an aggregate, which keeps its state over the rows of its group. A
     * scalar call whose constness the substitution changes is non-deterministic only when its factory or one of its
     * arguments is, counting the arguments it discards or ignores, which binding skips, so the rewrite keeps the flag
     * where binding might drop it. No
     * substitution rewrites a window function, which reads the rows of its window. An argument the function of the call
     * discards decides nothing, see {@link FunctionFactory#markDiscardedArguments}.
     */
    private int substitutedFlags(FunctionExpression call, ObjList<BoundExpression> arguments) {
        int flags = call.getFunctionFlags();
        final int constness = BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT;
        final FunctionFactory factory = call.getOverload().getFactory();
        final boolean hasDiscarded = factory.markDiscardedArguments(arguments, discardedArguments);
        boolean isConstant = true;
        boolean isFixed = true;
        boolean isNonDeterministic = factory.isNonDeterministic();
        final boolean isArgumentIgnoring = factory.isArgumentIgnoring();
        boolean isParallel = factory.supportsParallelism() && !ColumnType.isSymbol(call.getDataType());
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final int argumentFlags = arguments.getQuick(i).getFunctionFlags();
            isNonDeterministic |= (argumentFlags & BoundExpression.NON_DETERMINISTIC) != 0;
            if (hasDiscarded && discardedArguments.get(i)) {
                continue;
            }
            isParallel &= isArgumentIgnoring || (argumentFlags & BoundExpression.NO_PARALLELISM) == 0;
            final int originalFlags = call.argumentAt(i).getFunctionFlags();
            flags |= argumentFlags & ~originalFlags & PROPAGATED_FLAGS;
            flags &= argumentFlags | ~BoundExpression.STABLE_WITHIN_EXECUTION;
            isConstant &= (argumentFlags & BoundExpression.CONSTANT) != 0;
            isFixed &= (argumentFlags & constness) != 0;
        }
        if (call.isAggregate()) {
            if (isFixed && !isConstant && !factory.isGroupingSetIndicator()) {
                flags |= BoundExpression.RUNTIME_CONSTANT;
            } else {
                flags &= ~BoundExpression.RUNTIME_CONSTANT;
            }
        } else if (isConstnessDeclared(call, arguments)) {
            assert !call.isWindow() : "a substitution rewrites a window call";
            flags &= ~constness;
            flags |= factory.getConstness(arguments).flagsOf(isConstant, isFixed);
            if (!isNonDeterministic) {
                // as binding derives it, from the factory and the arguments: a constant in place of the argument that
                // made the call non-deterministic, as a bind variable does, leaves it deterministic
                flags &= ~BoundExpression.NON_DETERMINISTIC;
            }
        }
        if (!call.isAggregate() && !call.isWindow()) {
            // as binding derives it: a constant in place of a SYMBOL call, which runs on one thread, lets the call run
            // on several
            flags = isParallel ? flags & ~BoundExpression.NO_PARALLELISM : flags | BoundExpression.NO_PARALLELISM;
        }
        return flags;
    }

    /**
     * Adds the column, at the first equality, and the key of every equality of the OR tree to the call arguments.
     */
    private void collectKeyEqualities(BoundExpression expression, int columnId) {
        final FunctionExpression call = (FunctionExpression) expression;
        if (call.isOr()) {
            collectKeyEqualities(call.argumentAt(0), columnId);
            collectKeyEqualities(call.argumentAt(1), columnId);
            return;
        }
        final int valueIndex = LogicalPlans.isKeyColumn(call.argumentAt(0), columnId) ? 1 : 0;
        if (tmpArguments.getQuick(0) == null) {
            final BoundExpression column = call.argumentAt(1 - valueIndex);
            tmpArguments.setQuick(0, column);
            tmpPositions.setQuick(0, column.getPosition());
        }
        tmpArguments.add(call.argumentAt(valueIndex));
        tmpPositions.add(call.getArgumentPosition(valueIndex));
    }

    private FunctionExpression describeBooleanCall(FunctionFactoryDescriptor overload, BoundExpression left, BoundExpression right) {
        return describeBooleanCall(null, overload, left, right);
    }

    /**
     * Describes the call of the boolean overload over the two arguments into {@code probe}, or into a node of the pool
     * when it is null.
     */
    private FunctionExpression describeBooleanCall(
            @Nullable FunctionExpression probe,
            FunctionFactoryDescriptor overload,
            BoundExpression left,
            BoundExpression right
    ) {
        tmpArguments.clear();
        tmpPositions.clear();
        try {
            tmpArguments.add(left);
            tmpArguments.add(right);
            tmpPositions.add(left.getPosition());
            tmpPositions.add(right.getPosition());
            return describeCall(probe, overload, ColumnType.BOOLEAN, conjunctionFlags(left, right), right.getPosition());
        } finally {
            tmpArguments.clear();
            tmpPositions.clear();
        }
    }

    /**
     * Describes the call of the overload over the arguments and positions the temporary lists hold, recording the order
     * facts its factory declares for them, see {@link MonotonicTimestampFunctionFactory#recordOrderFacts}.
     */
    private FunctionExpression describeCall(FunctionFactoryDescriptor overload, int type, int flags, int position) {
        return describeCall(null, overload, type, flags, position);
    }

    /**
     * {@link #describeCall(FunctionFactoryDescriptor, int, int, int)} into {@code probe}, or into a node of the pool
     * when it is null.
     */
    private FunctionExpression describeCall(@Nullable FunctionExpression probe, FunctionFactoryDescriptor overload, int type, int flags, int position) {
        convertTemporalText(overload, tmpArguments, tmpPositions, false);
        final FunctionExpression call = probe != null ? probe : functions.next();
        return MonotonicTimestampFunctionFactory.recordOrderFacts(call.of(overload, tmpArguments, tmpPositions, type, flags, position),
                constantArguments);
    }

    /**
     * Describes the call over rewritten arguments, recording the order facts its factory declares for them, see
     * {@link MonotonicTimestampFunctionFactory#recordOrderFacts}: a constant in place of a column can make a call keep
     * the order of its timestamp, or stop reading one.
     */
    private FunctionExpression rewrite(FunctionExpression call, ObjList<BoundExpression> arguments, int flags) {
        convertTemporalText(call.getOverload(), arguments, call.getArgumentPositions(), call.isPolicyPredicate());
        final FunctionExpression rewritten = MonotonicTimestampFunctionFactory.recordOrderFacts(
                functions.next().of(call, arguments, flags), constantArguments);
        rewritten.copyFoldedSubqueriesFrom(call);
        return rewritten;
    }

    /**
     * Describes the call over the arguments a substitution rewrote, after the conversion of their text, see
     * {@link #rewrite}, with the flags those arguments give it, see {@link #substitutedFlags}.
     */
    private FunctionExpression substituted(FunctionExpression call, ObjList<BoundExpression> arguments) {
        convertTemporalText(call.getOverload(), arguments, call.getArgumentPositions(), call.isPolicyPredicate());
        final FunctionExpression rewritten = MonotonicTimestampFunctionFactory.recordOrderFacts(
                functions.next().of(call, arguments, substitutedFlags(call, arguments)), constantArguments);
        rewritten.copyFoldedSubqueriesFrom(call);
        return rewritten;
    }

    /**
     * Replaces each text argument of a call of the overload that its TIMESTAMP or DATE parameter receives by the
     * conversion of the text that {@link FunctionResolver#convertTemporalText(FunctionFactoryDescriptor,
     * FunctionResolver.TemporalTextArguments, boolean)} decides, the policy variant for a call an EXPIRE ROWS policy
     * states: the call of the conversion over the text at the argument's position, see
     * {@link FunctionExpression#ofConversion}. A call the binder bound records the conversion of every text a comparison
     * reads, so a substitution into it lands inside that conversion; what is left to convert is runtime-constant text a
     * substitution places in a parameter no comparison reads.
     */
    private void convertTemporalText(FunctionFactoryDescriptor overload, ObjList<BoundExpression> arguments, IntList positions, boolean isPolicy) {
        FunctionResolver.convertTemporalText(overload, rewrittenArguments.of(arguments, positions, isPolicy), isPolicy);
    }

    private BoundExpression conjunction(FunctionFactoryDescriptor overload, BoundExpression left, BoundExpression right, int position) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        // Match the selected factory's constant branches without constructing a
        // disposable function or taking ownership of a prepared child instance.
        if (left instanceof ConstantExpression constant && constant.getLongValue() == 0) {
            return falseConjunction(constant, firstAdministrative(left, right), left, right, position);
        }
        if (right instanceof ConstantExpression constant && constant.getLongValue() == 0) {
            return falseConjunction(constant, firstAdministrative(left, right), left, right, position);
        }
        if (left instanceof ConstantExpression constant && constant.getAdministrativeFact() == null) {
            return trueConjunction(constant, right);
        }
        if (right instanceof ConstantExpression constant && constant.getAdministrativeFact() == null) {
            return trueConjunction(constant, left);
        }
        return functions.next().ofConjunction(overload, left, right, conjunctionFlags(left, right), position);
    }

    /**
     * Copies a leaf, an expression other than a call, into a fresh description; a sub-query cursor stays shared, as
     * the instantiator keys sub-query reuse across its positions on its identity.
     */
    private BoundExpression copyLeaf(BoundExpression leaf) {
        final BoundExpression copy = switch (leaf) {
            case ColumnExpression column ->
                    columns.next().of(column.getColumnId(), column.getDataType(), column.getPosition(),
                            column.isDirectReference(), column.isCast());
            case OuterColumnExpression outer -> outerColumns.next().of(
                    outer.getColumnId(), outer.getDataType(), outer.getPosition(), outer.isSymbolTableStatic()
            );
            case ConstantExpression constant ->
                    constants.next().of(constant, constant.getSource() == null ? null : (FunctionExpression) copy(constant.getSource()));
            case BindVariableExpression parameter -> {
                final BindVariableExpression paramCopy = parameters.next().of(parameter.getName(), parameter.getDataType(),
                        parameter.getFunctionFlags(), parameter.getPosition(), parameter.isDirectReference());
                yield parameter.isPredefined() ? paramCopy.markPredefined() : paramCopy;
            }
            case TypeExpression type -> types.next().of(type.getDataType(), type.getPosition());
            case CursorExpression cursor -> cursor;
            case FunctionExpression _ -> throw new AssertionError("a call is no leaf");
        };
        if (copy != leaf) {
            copy.copyFoldedSubqueriesFrom(leaf);
            copy.copyInAllFoldedColumnsFrom(leaf);
        }
        return copy;
    }

    private static void collectAndInAllFoldedColumns(BoundExpression expression, BoundExpression target) {
        if (expression instanceof FunctionExpression call && call.isAnd()) {
            target.copyInAllFoldedColumnsFrom(call);
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectAndInAllFoldedColumns(call.argumentAt(i), target);
            }
        }
    }

    private static void collectAndInAllFoldedColumnsTo(BoundExpression expression, IntList sink) {
        if (expression instanceof FunctionExpression call && call.isAnd()) {
            final IntList cols = call.getInAllFoldedColumns();
            if (cols != null && cols.size() > 0) {
                sink.addAll(cols);
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectAndInAllFoldedColumnsTo(call.argumentAt(i), sink);
            }
        }
    }

    private static boolean hasAndInAllFoldedColumns(BoundExpression expression) {
        if (expression instanceof FunctionExpression call && call.isAnd()) {
            if (call.hasInAllFoldedColumns()) {
                return true;
            }
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (hasAndInAllFoldedColumns(call.argumentAt(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private TreeWalk extractUnretainedInAllColumn(BoundExpression expression) {
        final int count = expression.getInAllFoldedColumnCount();
        if (count > 0) {
            boolean hasUnretained = false;
            for (int i = 0; i < count; i++) {
                if (!retainedInAllColumnTest.test(expression.getInAllFoldedColumn(i))) {
                    hasUnretained = true;
                    break;
                }
            }
            if (hasUnretained) {
                if (extractedInAllCarrier == null) {
                    extractedInAllCarrier = newInAllCarrier(extractedInAllCarrierPosition);
                }
                extractedInAllCarrier.copyInAllFoldedColumnsFrom(expression);
                expression.clearInAllFoldedColumns();
            }
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk clearUnselectedPlanInAllColumns(LogicalPlan plan) {
        return walkPlanInAllColumns(plan, false);
    }

    private TreeWalk harvestPlanInAllColumns(LogicalPlan plan) {
        if (harvestLiveColumnIds == null) {
            plan.visitReads(inAllHarvestExpressionVisitor);
            return TreeWalk.CONTINUE;
        }
        return walkPlanInAllColumns(plan, true);
    }

    private TreeWalk walkPlanInAllColumns(LogicalPlan plan, boolean isLive) {
        final ExpressionVisitor visitor = isLive ? inAllHarvester : inAllClearer;
        switch (plan) {
            case ProjectPlan project -> {
                final OutputSchema output = project.getOutput();
                final ObjList<BoundExpression> expressions = project.getExpressions();
                for (int i = 0, n = expressions.size(); i < n; i++) {
                    if (harvestLiveColumnIds.contains(output.getColumnId(i)) == isLive) {
                        expressions.getQuick(i).walk(visitor);
                    }
                }
            }
            case WindowPlan window -> {
                final IntList columnIds = window.getFunctionColumnIds();
                final ObjList<FunctionExpression> functions = window.getFunctions();
                final ObjList<WindowSpec> specs = window.getSpecs();
                for (int i = 0, n = functions.size(); i < n; i++) {
                    if (harvestLiveColumnIds.contains(columnIds.getQuick(i)) == isLive) {
                        functions.getQuick(i).walk(visitor);
                        final WindowSpec spec = specs.getQuick(i);
                        if (spec.getAnchor() != null) {
                            spec.getAnchor().walk(visitor);
                        }
                        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
                        for (int j = 0, m = partitionBy.size(); j < m; j++) {
                            partitionBy.getQuick(j).walk(visitor);
                        }
                    }
                }
            }
            case GroupingPlan grouping -> {
                final OutputSchema output = grouping.getOutput();
                final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
                final int keyCount = keys.size();
                for (int i = 0; i < keyCount; i++) {
                    if (harvestLiveColumnIds.contains(output.getColumnId(i)) == isLive) {
                        keys.getQuick(i).walk(visitor);
                    }
                }
                final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
                for (int i = 0, n = aggregates.size(); i < n; i++) {
                    if (harvestLiveColumnIds.contains(output.getColumnId(keyCount + i)) == isLive) {
                        aggregates.getQuick(i).walk(visitor);
                    }
                }
                if (isLive && grouping instanceof SampleByPlan sample) {
                    if (sample.getFrom() != null) {
                        sample.getFrom().walk(inAllHarvester);
                    }
                    if (sample.getTo() != null) {
                        sample.getTo().walk(inAllHarvester);
                    }
                    final ObjList<BoundExpression> fillValues = sample.getFillValues();
                    for (int i = 0, n = fillValues.size(); i < n; i++) {
                        final BoundExpression v = fillValues.getQuick(i);
                        if (v != null) {
                            v.walk(inAllHarvester);
                        }
                    }
                }
            }
            case FillPlan fill -> {
                if (isLive) {
                    if (fill.getFrom() != null) {
                        fill.getFrom().walk(inAllHarvester);
                    }
                    if (fill.getTo() != null) {
                        fill.getTo().walk(inAllHarvester);
                    }
                    if (fill.getOffset() != null) {
                        fill.getOffset().walk(inAllHarvester);
                    }
                    if (fill.getTimezone() != null) {
                        fill.getTimezone().walk(inAllHarvester);
                    }
                }
                final IntList targets = fill.getTargetColumnIds();
                final ObjList<BoundExpression> values = fill.getValues();
                for (int i = 0, n = targets.size(); i < n; i++) {
                    if (harvestLiveColumnIds.contains(targets.getQuick(i)) == isLive) {
                        final BoundExpression v = values.getQuick(i);
                        if (v != null) {
                            v.walk(visitor);
                        }
                    }
                }
            }
            default -> {
                if (isLive) {
                    plan.visitReads(inAllHarvestExpressionVisitor);
                }
            }
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk collectInAllColumn(BoundExpression expression) {
        final int columnId = referencedColumnId(expression);
        if (columnId > -1) {
            inAllFoldedColumnTarget.addInAllFoldedColumn(columnId);
        }
        inAllFoldedColumnTarget.copyInAllFoldedColumnsFrom(expression);
        return TreeWalk.CONTINUE;
    }

    private void collectInAllColumnsOnto(BoundExpression target, @Nullable BoundExpression source) {
        if (source == null) {
            return;
        }
        inAllFoldedColumnTarget = target;
        try {
            source.walk(inAllColumnCollector);
        } finally {
            inAllFoldedColumnTarget = null;
        }
    }

    private TreeWalk collectFoldedSubquery(BoundExpression expression) {
        if (isPreservingViewSubqueries && expression instanceof CursorExpression cursor) {
            foldedSubqueryTarget.addFoldedSubquery(cursor.getSubquery());
        }
        foldedSubqueryTarget.copyFoldedSubqueriesFrom(expression);
        return TreeWalk.CONTINUE;
    }

    private void collectSubqueriesOnto(BoundExpression target, @Nullable BoundExpression source) {
        if (source == null) {
            return;
        }
        foldedSubqueryTarget = target;
        try {
            source.walk(foldedSubqueryCollector);
        } finally {
            foldedSubqueryTarget = null;
        }
    }

    private ConstantExpression falseConjunction(
            ConstantExpression constant,
            @Nullable RequirementFact fact,
            BoundExpression left,
            BoundExpression right,
            int position
    ) {
        final BoundExpression other = constant == left ? right : left;
        final boolean isInAll = constant.isInAllFolded()
                && !(other instanceof ConstantExpression otherConst
                && otherConst.getLongValue() == 0
                && !otherConst.isInAllFolded());
        final boolean isCollectingInAll = isPreservingViewSubqueries && isInAll;
        final boolean hasSubqueries = hasTrackedSubqueries(left) || hasTrackedSubqueries(right);
        if (!hasSubqueries && !isCollectingInAll && isInAll == constant.isInAllFolded()
                && (isInAll || !constant.hasInAllFoldedColumns())
                && constant.getDataType() == ColumnType.BOOLEAN
                && (fact == null || fact == constant.getAdministrativeFact())) {
            return constant;
        }
        if (isCollectingInAll && !hasSubqueries
                && constant.isInAllFolded()
                && constant.getDataType() == ColumnType.BOOLEAN
                && (fact == null || fact == constant.getAdministrativeFact())) {
            if (other instanceof ConstantExpression otherConst
                    && otherConst.getLongValue() == 0
                    && otherConst.isInAllFolded()
                    && otherConst.getDataType() == ColumnType.BOOLEAN
                    && (fact == null || fact == otherConst.getAdministrativeFact())
                    && otherConst.getInAllFoldedColumnCount() > constant.getInAllFoldedColumnCount()) {
                collectInAllColumnsOnto(otherConst, constant);
                return otherConst;
            }
            collectInAllColumnsOnto(constant, other);
            return constant;
        }
        final ConstantExpression result = constants.next().ofBoolean(false, position).withAdministrativeFact(fact);
        if (isInAll) {
            result.markInAllFolded();
            if (isPreservingViewSubqueries) {
                collectInAllColumnsOnto(result, left);
                collectInAllColumnsOnto(result, right);
            }
        }
        if (hasSubqueries) {
            collectSubqueriesOnto(result, left);
            collectSubqueriesOnto(result, right);
        }
        return result;
    }

    private void markInAllReads(LogicalPlan plan) {
        final OutputSchema output = plan.getOutput();
        if (plan instanceof ScanPlan scan) {
            for (int i = output.getColumnCount() - 1; i >= 0; i--) {
                final int id = output.getColumnId(i);
                if (inAllIds.contains(id)) {
                    matchedInAllIds.add(id);
                }
            }
            scan.markInAllColumns(inAllIds);
            return;
        }
        for (int i = output.getColumnCount() - 1; i >= 0; i--) {
            final int id = output.getColumnId(i);
            if (inAllIds.contains(id)) {
                matchedInAllIds.add(id);
                plan.visitOutputReads(i, inAllReadCollector);
            }
        }
        if (plan instanceof FillPlan fill) {
            final IntList targets = fill.getTargetColumnIds();
            final ObjList<BoundExpression> values = fill.getValues();
            for (int i = 0, n = targets.size(); i < n; i++) {
                if (inAllIds.contains(targets.getQuick(i))) {
                    final BoundExpression v = values.getQuick(i);
                    if (v != null) {
                        v.walk(inAllExpressionVisitor);
                    }
                }
            }
        }
        // Visit inputs in reverse order so LATERAL/UNNEST inputs expand their outer-column
        // references into inAllIds before earlier inputs' ScanPlans are marked.
        for (int i = plan.inputCount() - 1; i >= 0; i--) {
            markInAllReads(plan.inputAt(i));
        }
    }

    private boolean hasTrackedSubqueries(@Nullable BoundExpression expression) {
        if (expression == null) {
            return false;
        }
        if (expression.hasFoldedSubqueries() || isPreservingViewSubqueries && LogicalPlans.hasSubquery(expression)) {
            return true;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (hasTrackedSubqueries(call.argumentAt(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isOtherConjunct(BoundExpression conjunct) {
        return conjunct != removedConjunct;
    }

    private BoundExpression trueConjunction(ConstantExpression constant, BoundExpression other) {
        final boolean isPropagateInAll = constant.isInAllFolded()
                && other instanceof ConstantExpression otherConst
                && !otherConst.isInAllFolded();
        if (!constant.hasFoldedSubqueries() && !constant.hasInAllFoldedColumns() && !isPropagateInAll) {
            return other;
        }
        if (constant.isInAllFolded()
                && constant.getDataType() == ColumnType.BOOLEAN
                && !constant.hasFoldedSubqueries()
                && other instanceof ConstantExpression otherConst
                && otherConst.getLongValue() != 0
                && otherConst.isInAllFolded()
                && otherConst.getDataType() == ColumnType.BOOLEAN
                && otherConst.getAdministrativeFact() == null
                && !otherConst.hasFoldedSubqueries()) {
            if (otherConst.getInAllFoldedColumnCount() >= constant.getInAllFoldedColumnCount()) {
                otherConst.copyInAllFoldedColumnsFrom(constant);
                return otherConst;
            }
            constant.copyInAllFoldedColumnsFrom(otherConst);
            return constant;
        }
        final BoundExpression result = copy(other);
        if (constant.hasFoldedSubqueries()) {
            result.copyFoldedSubqueriesFrom(constant);
        }
        if (constant.hasInAllFoldedColumns()) {
            result.copyInAllFoldedColumnsFrom(constant);
        }
        if (isPropagateInAll) {
            ((ConstantExpression) result).markInAllFolded();
        }
        return result;
    }

    private BoundExpression retainConjunctsPreservingInAll0(BoundExpression predicate, ConjunctTest test) throws SqlException {
        if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
            if (predicate == null || test.test(predicate)) {
                return predicate;
            }
            predicate.walk(retainedDroppedInAllCollector);
            return null;
        }
        final int mark = rewriteArguments.getPos();
        try {
            final ObjList<BoundExpression> retained = rewriteArguments.next();
            LogicalPlans.collectConjuncts(call, retained);
            boolean isChanged = false;
            for (int i = 0, n = retained.size(); i < n; i++) {
                final BoundExpression conjunct = retained.getQuick(i);
                if (!test.test(conjunct)) {
                    conjunct.walk(retainedDroppedInAllCollector);
                    retained.setQuick(i, null);
                    isChanged = true;
                }
            }
            if (!isChanged) {
                return call;
            }
            final BoundExpression result = replaceConjuncts(call, retained);
            if (result == null) {
                collectAndInAllFoldedColumnsTo(call, retainedDroppedInAll);
            }
            return result;
        } finally {
            rewriteArguments.rewind(mark);
        }
    }

    /**
     * Maps the expression by the rule: each leaf to what the rule maps it to, a call the rule replaces whole to its
     * replacement, without mapping its arguments, and each other call over its mapped arguments to what the rule maps
     * the call to, when {@code isCopying} or the call has an argument the map changed; a call whose arguments it keeps
     * stays shared. The argument list a call borrows from {@link #rewriteArguments} returns to the pool once the rule
     * has built the call.
     */
    private BoundExpression map(BoundExpression expression, ExpressionMap rule, boolean isCopying) {
        if (expression == null) {
            return null;
        }
        if (!(expression instanceof FunctionExpression call)) {
            final BoundExpression mapped = rule.mapLeaf(expression);
            if (mapped == expression && rule.hasRemappedInAllColumn(expression)) {
                final BoundExpression copied = copyLeaf(expression);
                if (copied == expression) {
                    // CursorExpression stays shared by identity (see copyLeaf), so snapshot its
                    // in-ALL folded column ids before clearing and remapping them in place.
                    final int base = inAllRemapScratch.size();
                    try {
                        inAllRemapScratch.addAll(expression.getInAllFoldedColumns());
                        expression.clearInAllFoldedColumns();
                        rule.copyRemappedInAllColumns(inAllRemapScratch, base, inAllRemapScratch.size(), expression);
                    } finally {
                        inAllRemapScratch.setPos(base);
                    }
                    return expression;
                }
                copied.clearInAllFoldedColumns();
                rule.copyRemappedInAllColumns(expression, copied);
                return copied;
            }
            return mapped;
        }
        final BoundExpression replacement = rule.replaceCall(call);
        if (replacement != null) {
            if (call.hasInAllFoldedColumns()) {
                final BoundExpression target = replacement == call ? copy(replacement) : replacement;
                rule.copyRemappedInAllColumns(call, target);
                return target;
            }
            return replacement;
        }
        final int mark = rewriteArguments.getPos();
        try {
            final ObjList<BoundExpression> arguments = rewriteArguments.next();
            boolean isChanged = isCopying || rule.hasRemappedInAllColumn(call);
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                final BoundExpression mapped = map(argument, rule, isCopying);
                arguments.add(mapped);
                isChanged |= mapped != argument;
            }
            if (!isChanged) {
                return call;
            }
            final BoundExpression mapped = rule.mapCall(call, arguments);
            if (call.hasInAllFoldedColumns()) {
                rule.copyRemappedInAllColumns(call, mapped);
            }
            return mapped;
        } finally {
            rewriteArguments.rewind(mark);
        }
    }

    /**
     * Rejects the statement, at {@code position}, an expression the statement wrote, when the rewrite of
     * {@code original} into {@code rewritten} deepens the expression past the limit, see {@link #isDeepened}, else
     * returns the rewrite.
     */
    private BoundExpression checkDepth(BoundExpression original, BoundExpression rewritten, int position) throws SqlException {
        if (isDeepened(original, rewritten)) {
            throw SqlException.$(position, "expression is too deeply nested [max=")
                    .put(configuration.getSqlExpressionMaxDepth()).put(']');
        }
        return rewritten;
    }

    private BoundExpression substituteColumn0(BoundExpression expression, int columnId, BoundExpression replacement) {
        substitutedColumnId.clear();
        substitutedColumnId.add(columnId);
        substitutedValue.clear();
        substitutedValue.add(replacement);
        try {
            return map(expression, substitution.of(substitutedColumnId, substitutedValue), false);
        } finally {
            substitutedValue.clear();
        }
    }

    /**
     * Replaces columns in the original expression only, copying each replacement without rewriting its columns;
     * preparations stay with the originals.
     */
    private BoundExpression substituteColumns(BoundExpression expression, IntList columnIds, ObjList<BoundExpression> replacements) {
        isReplacementPlaced = true;
        return map(expression, substitution.of(columnIds, replacements), false);
    }

    /**
     * Decides whether a column id stays on the expression being pushed down.
     */
    @FunctionalInterface
    public interface ColumnIdPredicate {
        boolean test(int columnId);
    }

    /**
     * The two sides {@link #splitConjuncts} leaves: the conjuncts that passed its test and those that failed, each in
     * their order, null where empty. The caller owns it and reads it before its next split.
     */
    public static final class ConjunctSplit implements Mutable {
        private BoundExpression matched;
        private BoundExpression remainder;

        @Override
        public void clear() {
            matched = null;
            remainder = null;
        }

        public BoundExpression getMatched() {
            return matched;
        }

        public BoundExpression getRemainder() {
            return remainder;
        }
    }

    /**
     * Decides whether a conjunct of an AND tree passes.
     */
    @FunctionalInterface
    public interface ConjunctTest {
        boolean test(BoundExpression conjunct) throws SqlException;
    }

    /**
     * What {@link #map} makes of an expression: the expression in place of each leaf, an expression other than a call,
     * the expression in place of a call it replaces whole, by default none, and the expression in place of any other
     * call over its mapped arguments, by default the call's description over them.
     */
    private abstract class ExpressionMap {

        final void copyRemappedInAllColumns(BoundExpression source, BoundExpression target) {
            final IntList ids = source.getInAllFoldedColumns();
            if (ids != null) {
                copyRemappedInAllColumns(ids, 0, ids.size(), target);
            }
        }

        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            for (int i = from; i < to; i++) {
                target.addInAllFoldedColumn(ids.getQuick(i));
            }
        }

        boolean hasRemappedInAllColumn(BoundExpression expression) {
            return false;
        }

        BoundExpression mapCall(FunctionExpression call, ObjList<BoundExpression> arguments) {
            return rewrite(call, arguments, call.getFunctionFlags());
        }

        abstract BoundExpression mapLeaf(BoundExpression leaf);

        /**
         * The expression in place of the call, whose arguments the map then leaves unmapped, or null to map the call
         * over its mapped arguments.
         */
        BoundExpression replaceCall(FunctionExpression call) {
            return null;
        }
    }

    // Reads each column and outer column the map holds under its mapped id, as a column.
    private final class ColumnRemap extends ExpressionMap {
        private IntIntHashMap columnIds;

        @Override
        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            for (int i = from; i < to; i++) {
                final int id = ids.getQuick(i);
                final int mapped = columnIds.get(id);
                target.addInAllFoldedColumn(mapped >= 0 ? mapped : id);
            }
        }

        @Override
        boolean hasRemappedInAllColumn(BoundExpression expression) {
            final IntList ids = expression.getInAllFoldedColumns();
            if (ids == null) {
                return false;
            }
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (columnIds.get(ids.getQuick(i)) >= 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (leaf instanceof ColumnExpression column) {
                final int columnId = columnIds.get(column.getColumnId());
                if (columnId < 0) {
                    return column;
                }
                final ColumnExpression mapped = columns.next().of(columnId, column.getDataType(), column.getPosition(), column.isDirectReference(), column.isCast());
                mapped.copyFoldedSubqueriesFrom(column);
                copyRemappedInAllColumns(column, mapped);
                return mapped;
            }
            if (leaf instanceof OuterColumnExpression outer) {
                final int columnId = columnIds.get(outer.getColumnId());
                if (columnId < 0) {
                    return outer;
                }
                final ColumnExpression mapped = columns.next().of(columnId, outer.getDataType(), outer.getPosition());
                mapped.copyFoldedSubqueriesFrom(outer);
                copyRemappedInAllColumns(outer, mapped);
                return mapped;
            }
            return leaf;
        }

        private ColumnRemap of(IntIntHashMap columnIds) {
            this.columnIds = columnIds;
            return this;
        }
    }

    // Reads each column through a projection of plain columns, moving or copying descriptions.
    private final class ProjectionRemap extends ExpressionMap {
        private boolean isMoving;
        private ProjectPlan projection;

        @Override
        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            final OutputSchema output = projection.getOutput();
            for (int i = from; i < to; i++) {
                final int id = ids.getQuick(i);
                final int index = output.getColumnIndexById(id);
                if (index >= 0) {
                    collectInAllColumnsOnto(target, projection.getExpressions().getQuick(index));
                } else {
                    target.addInAllFoldedColumn(id);
                }
            }
        }

        @Override
        boolean hasRemappedInAllColumn(BoundExpression expression) {
            final IntList ids = expression.getInAllFoldedColumns();
            if (ids == null) {
                return false;
            }
            final OutputSchema output = projection.getOutput();
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (output.getColumnIndexById(ids.getQuick(i)) >= 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                if (isMoving) {
                    return leaf;
                }
                final BoundExpression copy = copyLeaf(leaf);
                if (copy != leaf && leaf.hasInAllFoldedColumns()) {
                    copy.clearInAllFoldedColumns();
                    copyRemappedInAllColumns(leaf, copy);
                }
                return copy;
            }
            final ColumnExpression input = projectionColumn(projection, column.getColumnId(), column.getDataType());
            final boolean isDirectReference = column.isDirectReference() && input.isDirectReference();
            final boolean isCast = column.isCast() || input.isCast();
            if (isMoving && !input.hasFoldedSubqueries() && !input.hasInAllFoldedColumns() && !hasRemappedInAllColumn(column)
                    && input.getColumnId() == column.getColumnId()
                    && isDirectReference == column.isDirectReference() && isCast == column.isCast()) {
                return column;
            }
            final ColumnExpression mapped = columns.next().of(input.getColumnId(), column.getDataType(), column.getPosition(), isDirectReference, isCast);
            mapped.copyFoldedSubqueriesFrom(column);
            mapped.copyFoldedSubqueriesFrom(input);
            copyRemappedInAllColumns(column, mapped);
            mapped.copyInAllFoldedColumnsFrom(input);
            return mapped;
        }

        private ProjectionRemap of(ProjectPlan projection, boolean isMoving) {
            this.projection = projection;
            this.isMoving = isMoving;
            return this;
        }
    }

    // Replaces each column with its own copy of the expression the projection computes for it.
    private final class ProjectionSubstitution extends ExpressionMap {
        private ProjectPlan projection;

        @Override
        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            final OutputSchema output = projection.getOutput();
            for (int i = from; i < to; i++) {
                final int id = ids.getQuick(i);
                final int index = output.getColumnIndexById(id);
                if (index >= 0) {
                    collectInAllColumnsOnto(target, projection.getExpressions().getQuick(index));
                } else {
                    target.addInAllFoldedColumn(id);
                }
            }
        }

        @Override
        boolean hasRemappedInAllColumn(BoundExpression expression) {
            final IntList ids = expression.getInAllFoldedColumns();
            if (ids == null) {
                return false;
            }
            final OutputSchema output = projection.getOutput();
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (output.getColumnIndexById(ids.getQuick(i)) >= 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        BoundExpression mapCall(FunctionExpression call, ObjList<BoundExpression> arguments) {
            return substituted(call, arguments);
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                return leaf;
            }
            final int index = projection.getOutput().getColumnIndexById(column.getColumnId());
            final BoundExpression projected = projection.getExpressions().getQuick(index);
            if (projected instanceof ColumnExpression projectedColumn) {
                final ColumnExpression mapped = columns.next().of(projectedColumn.getColumnId(), column.getDataType(), column.getPosition(),
                        column.isDirectReference() && projectedColumn.isDirectReference(), column.isCast() || projectedColumn.isCast());
                mapped.copyFoldedSubqueriesFrom(column);
                mapped.copyFoldedSubqueriesFrom(projectedColumn);
                copyRemappedInAllColumns(column, mapped);
                mapped.copyInAllFoldedColumnsFrom(projectedColumn);
                return mapped;
            }
            final FunctionExpression mapped = ((FunctionExpression) copy(projected)).markProjectedOffset();
            mapped.copyFoldedSubqueriesFrom(column);
            copyRemappedInAllColumns(column, mapped);
            return mapped;
        }

        private ProjectionSubstitution of(ProjectPlan projection) {
            this.projection = projection;
            return this;
        }
    }

    // Copies, reading each column under the id the map holds for it, which it holds for every column read.
    private final class RemappedCopy extends ExpressionMap {
        private IntIntHashMap columnIds;

        @Override
        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            for (int i = from; i < to; i++) {
                final int id = ids.getQuick(i);
                final int mapped = columnIds.get(id);
                target.addInAllFoldedColumn(mapped >= 0 ? mapped : id);
            }
        }

        @Override
        boolean hasRemappedInAllColumn(BoundExpression expression) {
            final IntList ids = expression.getInAllFoldedColumns();
            if (ids == null) {
                return false;
            }
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (columnIds.get(ids.getQuick(i)) >= 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                final BoundExpression copy = copyLeaf(leaf);
                if (copy != leaf && leaf.hasInAllFoldedColumns()) {
                    copy.clearInAllFoldedColumns();
                    copyRemappedInAllColumns(leaf, copy);
                }
                return copy;
            }
            final int columnId = columnIds.get(column.getColumnId());
            if (columnId < 0) {
                throw new IllegalArgumentException("column outside the column map");
            }
            final ColumnExpression mapped = columns.next().of(columnId, column.getDataType(), column.getPosition(), column.isDirectReference(), column.isCast());
            mapped.copyFoldedSubqueriesFrom(column);
            copyRemappedInAllColumns(column, mapped);
            return mapped;
        }

        private RemappedCopy of(IntIntHashMap columnIds) {
            this.columnIds = columnIds;
            return this;
        }
    }

    // The arguments of a call the rewriter describes, whose temporal text it converts.
    private final class RewrittenArguments implements FunctionResolver.TemporalTextArguments<RuntimeException> {
        private ObjList<BoundExpression> arguments;
        private boolean isPolicy;
        private IntList positions;

        @Override
        public void convertArgument(int index, FunctionFactoryDescriptor conversion, int type) {
            final int position = positions.getQuick(index);
            final FunctionExpression converted = functions.next().ofConversion(conversion, arguments.getQuick(index), types.next().of(type, position), position);
            if (isPolicy) {
                converted.markPolicyPredicate();
            }
            arguments.setQuick(index, converted);
        }

        @Override
        public int getArgumentCount() {
            return arguments.size();
        }

        @Override
        public int getArgumentFlags(int index) {
            return arguments.getQuick(index).getFunctionFlags();
        }

        @Override
        public int getArgumentType(int index) {
            return arguments.getQuick(index).getDataType();
        }

        private RewrittenArguments of(ObjList<BoundExpression> arguments, IntList positions, boolean isPolicy) {
            this.arguments = arguments;
            this.positions = positions;
            this.isPolicy = isPolicy;
            return this;
        }
    }

    // Replaces each column the list holds with its replacement, placed whole once, see isReplacementPlaced, and copied
    // at every further reference.
    private final class Substitution extends ExpressionMap {
        private IntList columnIds;
        private ObjList<BoundExpression> replacements;

        @Override
        void copyRemappedInAllColumns(IntList ids, int from, int to, BoundExpression target) {
            for (int i = from; i < to; i++) {
                final int id = ids.getQuick(i);
                final int index = columnIds.indexOf(id, 0, columnIds.size());
                if (index >= 0) {
                    collectInAllColumnsOnto(target, replacements.getQuick(index));
                } else {
                    target.addInAllFoldedColumn(id);
                }
            }
        }

        @Override
        boolean hasRemappedInAllColumn(BoundExpression expression) {
            final IntList ids = expression.getInAllFoldedColumns();
            if (ids == null) {
                return false;
            }
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (columnIds.indexOf(ids.getQuick(i), 0, columnIds.size()) >= 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        BoundExpression mapCall(FunctionExpression call, ObjList<BoundExpression> arguments) {
            return substituted(call, arguments);
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                return leaf;
            }
            final int index = columnIds.indexOf(column.getColumnId(), 0, columnIds.size());
            if (index < 0) {
                return leaf;
            }
            final BoundExpression replacement = replacements.getQuick(index);
            if (isReplacementPlaced || column.hasFoldedSubqueries() || column.hasInAllFoldedColumns()) {
                final BoundExpression copied = copy(replacement);
                copied.copyFoldedSubqueriesFrom(column);
                copyRemappedInAllColumns(column, copied);
                return copied;
            }
            isReplacementPlaced = true;
            return replacement;
        }

        private Substitution of(IntList columnIds, ObjList<BoundExpression> replacements) {
            this.columnIds = columnIds;
            this.replacements = replacements;
            return this;
        }
    }
}
