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
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.std.BitSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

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
    // Maximum expression node count allowed when an optional substitution expands columns.
    // Caps exponential AST blowup (e.g. pushing filters through deep computed UNION ALL projections).
    private static final int MAX_SUBSTITUTED_NODES = 1_024;
    private static final int PROPAGATED_FLAGS = BoundExpression.NON_DETERMINISTIC | BoundExpression.RANDOM
            | BoundExpression.NO_RANDOM_ACCESS | BoundExpression.NO_PARALLELISM | BoundExpression.SERIAL;
    private final ObjList<BoundExpression> tmpArguments;
    private final MonotonicTimestampFunctionFactory.ConstantArguments constantArguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
    private final CallReplacement callReplacement = new CallReplacement();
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
            if (leaf instanceof ColumnExpression column) {
                final ConstantExpression mapped = constants.next().ofNullOfType(column.getDataType(), column.getPosition());
                mapped.copyFoldedSubqueriesFrom(column);
                return mapped;
            }
            return copyLeaf(leaf);
        }
    };
    private final ObjectPool<OuterColumnExpression> outerColumns;
    private final ExpressionMap outerColumnsMap = new ExpressionMap() {
        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (leaf instanceof ColumnExpression column) {
                final int index = outerColumnScope.getColumnIndexById(column.getColumnId());
                if (index >= 0) {
                    hasOuterColumnMapped = true;
                    final OuterColumnExpression mapped = outerColumns.next().of(
                            column.getColumnId(),
                            column.getDataType(),
                            column.getPosition(),
                            outerColumnScope.isSymbolTableStatic(index)
                    );
                    mapped.copyFoldedSubqueriesFrom(column);
                    return mapped;
                }
            } else if (leaf instanceof OuterColumnExpression) {
                hasOuterColumnMapped = true;
            }
            return copyLeaf(leaf);
        }
    };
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
    private final IntList replacementNodes = new IntList();
    private final IntList substitutedColumnId = new IntList(1);
    private final ObjList<BoundExpression> substitutedValue = new ObjList<>(1);
    private final ObjectPool<TypeExpression> types;
    private final IntObjHashMap<Subquery> valueSubqueriesByColumnId = new IntObjHashMap<>();
    private final ExpressionVisitor foldedSubqueryCollector = this::collectFoldedSubquery;
    // the conjuncts other than the one removeConjunct() drops
    private final ConjunctTest otherConjuncts = this::isOtherConjunct;
    private BoundExpression foldedSubqueryTarget;
    private boolean hasOuterColumnMapped;
    private boolean isPreservingOuterColumns;
    // Records expression sub-queries dropped by false-conjunction folds onto the resulting ConstantExpression during a
    // view definition compile so surviving WHERE clauses lend their columns while pruned expressions still drop them.
    // clear() leaves this unchanged; the caller that sets it resets it.
    private boolean isPreservingViewSubqueries;
    private boolean isReplacementPlaced;
    private OutputSchema outerColumnScope;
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
        rewriteArguments.clear();
        callReplacement.of(null);
        columnRemap.of(null);
        projectionRemap.of(null, false);
        projectionSubstitution.of(null);
        remappedCopy.of(null);
        rewrittenArguments.of(null, null, false);
        substitution.of(null, null);
        replacementNodes.clear();
        substitutedColumnId.clear();
        substitutedValue.clear();
        valueSubqueriesByColumnId.clear();
        foldedSubqueryTarget = null;
        guardedFilterProbe.clear();
        hasOuterColumnMapped = false;
        isPreservingOuterColumns = false;
        isReplacementPlaced = false;
        outerColumnScope = null;
        removedConjunct = null;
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
        return conjunction(FunctionResolver.intrinsicConjunction(), left, right, position);
    }

    /**
     * The filter combined with constant conjuncts: a constant false replaces the filter as a literal, a constant true
     * drops out.
     */
    public BoundExpression combineConstantFilter(BoundExpression filter, BoundExpression constantFilter, int position) throws SqlException {
        if (constantFilter instanceof ConstantExpression constant) {
            if (constant.getLongValue() == 0) {
                final RequirementFact fact = firstAdministrative(filter, constant);
                final boolean hasSubqueries = hasTrackedSubqueries(filter) || hasTrackedSubqueries(constant);
                if (!hasSubqueries && (fact == null || fact == constant.getAdministrativeFact())) {
                    return constant.markLiteral();
                }
                final ConstantExpression result = constants.next()
                        .ofBoolean(false, constant.getPosition())
                        .markLiteral()
                        .withAdministrativeFact(fact);
                if (hasSubqueries) {
                    collectSubqueriesOnto(result, filter);
                    collectSubqueriesOnto(result, constant);
                }
                return result;
            }
            if (constant.getAdministrativeFact() == null) {
                if (!constant.hasFoldedSubqueries()) {
                    return filter;
                }
                if (filter == null) {
                    return constant;
                }
                final BoundExpression result = copy(filter);
                result.copyFoldedSubqueriesFrom(constant);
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
                if (overload.getScalarLowering() != ScalarLowering.Operation.IN_SYMBOL) {
                    return null;
                }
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

    public ConstantExpression newBooleanConstant(boolean value, int position, @Nullable RequirementFact fact) {
        return constants.next().ofBoolean(value, position).withAdministrativeFact(fact);
    }

    /**
     * The NULL of the type, as a constant, see {@link ConstantExpression#ofNullOfType}.
     */
    public BoundExpression newNullConstant(int type, int position) {
        return constants.next().ofNullOfType(type, position);
    }

    public ConstantExpression newNullConstant(int type, int position, @Nullable RequirementFact fact) {
        return constants.next().ofNullOfType(type, position).withAdministrativeFact(fact);
    }

    public ConstantExpression withAdministrativeFact(ConstantExpression constant, @Nullable RequirementFact fact) {
        if (constant.getAdministrativeFact() == fact) {
            return constant;
        }
        final ConstantExpression copy = constants.next().of(constant, constant.getSource()).withAdministrativeFact(fact);
        copy.copyFoldedSubqueriesFrom(constant);
        return copy;
    }

    public BoundExpression newFalseConstant(int position) {
        return constants.next().ofBoolean(false, position);
    }

    /**
     * The disjunction of {@code left} and {@code right} by the overload of {@code original}, a disjunction they come from.
     */
    public BoundExpression newDisjunction(FunctionExpression original, BoundExpression left, BoundExpression right) {
        assert original.isOr();
        return describeBooleanCall(original.getOverload(), left, right);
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
     * A copy of the expression over the row whose every column is NULL, as the row a join NULL-extends: each column read as the
     * value a NULL record holds for its type, see {@link ConstantExpression#ofNullOfType}.
     */
    public BoundExpression overNullRow(BoundExpression expression) {
        return map(expression, nullRow, true);
    }

    /**
     * The call over {@code arguments}, which the caller rewrote, with the flags those arguments give it, see
     * {@link #substitutedFlags}. One AND holds the conjuncts of the ANDs among its arguments, as
     * {@link #combineConjunction} joins them, so that equal guards compare equal however the query grouped their
     * conjuncts, unless a constant operand was kept alongside an observed call.
     */
    public FunctionExpression overArguments(FunctionExpression call, ObjList<BoundExpression> arguments) {
        return call.isAnd() && !hasConstantArgument(arguments)
                ? (FunctionExpression) replaceConjuncts(call, arguments)
                : substituted(call, arguments);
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
    public boolean isPreservingOuterColumns() {
        return isPreservingOuterColumns;
    }

    public void setPreservingOuterColumns(boolean isPreservingOuterColumns) {
        this.isPreservingOuterColumns = isPreservingOuterColumns;
    }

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
     * Returns the expression with what the rule returns in place of each call it replaces, whose arguments it does not
     * see. Unchanged sub-expressions are shared.
     */
    public BoundExpression replaceCalls(BoundExpression expression, CallRule rule) {
        return map(expression, callReplacement.of(rule), false);
    }

    /**
     * The conjunction of what a rewrite left of the conjuncts that {@link LogicalPlans#collectConjuncts} lists for the
     * AND {@code original}, a null element for each it dropped, at the position of the original and with the sub-queries
     * folded into it; null when nothing is left. The caller keeps the list.
     */
    public BoundExpression replaceConjuncts(FunctionExpression original, ObjList<BoundExpression> conjuncts) {
        assert original.isAnd();
        BoundExpression conjunction = null;
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            conjunction = conjunction(original.getOverload(), conjunction, conjuncts.getQuick(i), original.getPosition());
        }
        if (conjunction != null && hasFoldedSubqueriesOfAnds(original)) {
            if (conjuncts.indexOf(conjunction) > -1) {
                conjunction = copy(conjunction);
            }
            copyFoldedSubqueriesOfAnds(original, conjunction);
        }
        return conjunction;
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
        if (exceedsNodeLimitForColumns(expression, columnIds, replacements)) {
            return null;
        }
        final BoundExpression substituted = substituteColumns(expression, columnIds, replacements);
        return isDeepened(expression, substituted) ? null : substituted;
    }

    /**
     * Substitutes as {@link #substituteProjection} does; null, for the caller to decline the rewrite, when the
     * substitution deepens the expression past the limit, see {@link #isDeepened}, or expands it past the node budget.
     */
    public @Nullable BoundExpression trySubstituteProjection(BoundExpression expression, ProjectPlan projection) {
        if (exceedsNodeLimitForProjection(expression, projection)) {
            return null;
        }
        final BoundExpression substituted = substituteProjection(expression, projection);
        return isDeepened(expression, substituted) ? null : substituted;
    }

    public void recordValueSubqueryColumn(int columnId, Subquery subquery) {
        valueSubqueriesByColumnId.put(columnId, subquery);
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
     * Replaces each column of the projection with the expression the projection computes for it: an input column or
     * a timestamp offset. A column of another plan stays. Each reference reads its own copy of the projected
     * expression, so the projection keeps its own preparation.
     */
    public BoundExpression substituteProjection(BoundExpression expression, ProjectPlan projection) {
        return map(expression, projectionSubstitution.of(projection), true);
    }

    /**
     * Whether the most recent {@link #toOuterColumns} call mapped any column of its scope or saw an existing outer column.
     */
    public boolean hasOuterColumnMapped() {
        return hasOuterColumnMapped;
    }

    /**
     * Copies {@code expression}, converting every {@link ColumnExpression} whose id belongs to {@code scope} into an
     * {@link OuterColumnExpression} so the expression can evaluate inside a correlated sub-query over {@code scope}.
     */
    public BoundExpression toOuterColumns(BoundExpression expression, OutputSchema scope) {
        hasOuterColumnMapped = false;
        outerColumnScope = scope;
        try {
            return map(expression, outerColumnsMap, false);
        } finally {
            outerColumnScope = null;
        }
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

    private static boolean hasConstantArgument(ObjList<BoundExpression> arguments) {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (arguments.getQuick(i) instanceof ConstantExpression) {
                return true;
            }
        }
        return false;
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
        int serialFlag = factory.supportsParallelism() ? 0 : BoundExpression.SERIAL;
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final int argumentFlags = arguments.getQuick(i).getFunctionFlags();
            isNonDeterministic |= (argumentFlags & BoundExpression.NON_DETERMINISTIC) != 0;
            if (hasDiscarded && discardedArguments.get(i)) {
                continue;
            }
            isParallel &= isArgumentIgnoring || (argumentFlags & BoundExpression.NO_PARALLELISM) == 0;
            serialFlag |= isArgumentIgnoring ? 0 : argumentFlags & BoundExpression.SERIAL;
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
            flags = flags & ~BoundExpression.SERIAL | serialFlag;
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
        if (left instanceof ConstantExpression leftConst && right instanceof ConstantExpression rightConst) {
            final ConstantExpression combined = withAdministrativeFact(rightConst, firstAdministrative(leftConst, rightConst));
            return trueConjunction(leftConst, combined);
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
                if (parameter.isPredefined()) {
                    paramCopy.markPredefined();
                }
                if (parameter.isDynamicType()) {
                    paramCopy.markDynamicType();
                }
                yield paramCopy;
            }
            case TypeExpression type -> types.next().of(type.getDataType(), type.getPosition());
            case CursorExpression cursor -> cursor;
            case FunctionExpression _ -> throw new AssertionError("a call is no leaf");
        };
        if (copy != leaf) {
            copy.copyFoldedSubqueriesFrom(leaf);
        }
        return copy;
    }

    private TreeWalk collectFoldedSubquery(BoundExpression expression) {
        if (isPreservingViewSubqueries) {
            if (expression instanceof CursorExpression cursor) {
                foldedSubqueryTarget.addFoldedSubquery(cursor.getSubquery());
            } else if (valueSubqueriesByColumnId.size() > 0 && expression instanceof ColumnExpression column) {
                final Subquery subquery = valueSubqueriesByColumnId.get(column.getColumnId());
                if (subquery != null) {
                    foldedSubqueryTarget.addFoldedSubquery(subquery);
                }
            }
        }
        foldedSubqueryTarget.copyFoldedSubqueriesFrom(expression);
        return TreeWalk.CONTINUE;
    }

    public void collectSubqueriesOnto(BoundExpression target, @Nullable BoundExpression source) {
        if (source == null) {
            return;
        }
        final BoundExpression previousTarget = foldedSubqueryTarget;
        foldedSubqueryTarget = target;
        try {
            source.walk(foldedSubqueryCollector);
        } finally {
            foldedSubqueryTarget = previousTarget;
        }
    }

    private static int countNodes(BoundExpression expression, int cap) {
        if (cap <= 0) {
            return 1;
        }
        int total = 1;
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n && total <= cap; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null) {
                    total += countNodes(argument, cap - total + 1);
                }
            }
        }
        return total;
    }

    private static int countSubstitutedNodesForColumns(
            BoundExpression expression,
            IntList columnIds,
            ObjList<BoundExpression> replacements,
            IntList replacementSizes,
            int cap
    ) {
        if (cap <= 0) {
            return 1;
        }
        if (expression instanceof ColumnExpression column) {
            final int index = columnIds.indexOf(column.getColumnId(), 0, columnIds.size());
            if (index < 0) {
                return 1;
            }
            int size = replacementSizes.getQuick(index);
            if (size < 0) {
                size = countNodes(replacements.getQuick(index), MAX_SUBSTITUTED_NODES);
                replacementSizes.setQuick(index, size);
            }
            return size;
        }
        int total = 1;
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n && total <= cap; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null) {
                    total += countSubstitutedNodesForColumns(argument, columnIds, replacements, replacementSizes, cap - total + 1);
                }
            }
        }
        return total;
    }

    private static int countSubstitutedNodesForProjection(
            BoundExpression expression,
            OutputSchema output,
            ObjList<BoundExpression> expressions,
            IntList replacementSizes,
            int cap
    ) {
        if (cap <= 0) {
            return 1;
        }
        if (expression instanceof ColumnExpression column) {
            final int index = output.getColumnIndexById(column.getColumnId());
            if (index < 0) {
                return 1;
            }
            int size = replacementSizes.getQuick(index);
            if (size < 0) {
                size = countNodes(expressions.getQuick(index), MAX_SUBSTITUTED_NODES);
                replacementSizes.setQuick(index, size);
            }
            return size;
        }
        int total = 1;
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n && total <= cap; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null) {
                    total += countSubstitutedNodesForProjection(argument, output, expressions, replacementSizes, cap - total + 1);
                }
            }
        }
        return total;
    }

    private static boolean hasExpandingReplacementForColumns(
            BoundExpression expression,
            IntList columnIds,
            ObjList<BoundExpression> replacements,
            IntList replacementSizes
    ) {
        if (expression instanceof ColumnExpression column) {
            final int index = columnIds.indexOf(column.getColumnId(), 0, columnIds.size());
            if (index < 0) {
                return false;
            }
            int size = replacementSizes.getQuick(index);
            if (size < 0) {
                size = countNodes(replacements.getQuick(index), 1);
                replacementSizes.setQuick(index, size);
            }
            return size > 1;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null && hasExpandingReplacementForColumns(argument, columnIds, replacements, replacementSizes)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasExpandingReplacementForProjection(
            BoundExpression expression,
            OutputSchema output,
            ObjList<BoundExpression> expressions,
            IntList replacementSizes
    ) {
        if (expression instanceof ColumnExpression column) {
            final int index = output.getColumnIndexById(column.getColumnId());
            if (index < 0) {
                return false;
            }
            int size = replacementSizes.getQuick(index);
            if (size < 0) {
                size = countNodes(expressions.getQuick(index), 1);
                replacementSizes.setQuick(index, size);
            }
            return size > 1;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null && hasExpandingReplacementForProjection(argument, output, expressions, replacementSizes)) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean exceedsNodeLimitForColumns(BoundExpression expression, IntList columnIds, ObjList<BoundExpression> replacements) {
        replacementNodes.setAll(columnIds.size(), -1);
        final int estimated = countSubstitutedNodesForColumns(expression, columnIds, replacements, replacementNodes, MAX_SUBSTITUTED_NODES);
        if (estimated <= MAX_SUBSTITUTED_NODES) {
            return false;
        }
        final int original = countNodes(expression, MAX_SUBSTITUTED_NODES);
        if (original <= MAX_SUBSTITUTED_NODES) {
            return true;
        }
        // The original expression already exceeds the cap; only decline when a substitution expands it.
        return hasExpandingReplacementForColumns(expression, columnIds, replacements, replacementNodes);
    }

    private boolean exceedsNodeLimitForProjection(BoundExpression expression, ProjectPlan projection) {
        final OutputSchema output = projection.getOutput();
        final ObjList<BoundExpression> expressions = projection.getExpressions();
        replacementNodes.setAll(expressions.size(), -1);
        final int estimated = countSubstitutedNodesForProjection(expression, output, expressions, replacementNodes, MAX_SUBSTITUTED_NODES);
        if (estimated <= MAX_SUBSTITUTED_NODES) {
            return false;
        }
        final int original = countNodes(expression, MAX_SUBSTITUTED_NODES);
        if (original <= MAX_SUBSTITUTED_NODES) {
            return true;
        }
        return hasExpandingReplacementForProjection(expression, output, expressions, replacementNodes);
    }

    private ConstantExpression falseConjunction(
            ConstantExpression constant,
            @Nullable RequirementFact fact,
            BoundExpression left,
            BoundExpression right,
            int position
    ) {
        final boolean hasSubqueries = hasTrackedSubqueries(left) || hasTrackedSubqueries(right);
        if (!hasSubqueries && constant.getDataType() == ColumnType.BOOLEAN && (fact == null || fact == constant.getAdministrativeFact())) {
            return constant;
        }
        final ConstantExpression result = constants.next().ofBoolean(false, position).withAdministrativeFact(fact);
        if (hasSubqueries) {
            collectSubqueriesOnto(result, left);
            collectSubqueriesOnto(result, right);
        }
        return result;
    }

    public boolean hasTrackedSubqueries(@Nullable BoundExpression expression) {
        if (expression == null) {
            return false;
        }
        if (expression.hasFoldedSubqueries() || isPreservingViewSubqueries && LogicalPlans.hasSubquery(expression)) {
            return true;
        }
        if (isPreservingViewSubqueries
                && valueSubqueriesByColumnId.size() > 0
                && expression instanceof ColumnExpression column
                && valueSubqueriesByColumnId.get(column.getColumnId()) != null) {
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
        if (!constant.hasFoldedSubqueries()) {
            return other;
        }
        final BoundExpression result = copy(other);
        result.copyFoldedSubqueriesFrom(constant);
        return result;
    }

    /**
     * Maps the expression by the rule: each leaf to what the rule maps it to, a call the rule replaces whole to its
     * replacement, without mapping its arguments, and each other call over its mapped arguments to what the rule maps
     * the call to, when {@code isCopying} or the call has an argument the map changed; a call whose arguments it keeps
     * stays shared. The argument list a call borrows from {@link #rewriteArguments} returns to the pool once the rule
     * has built the call.
     */
    private BoundExpression map(BoundExpression expression, ExpressionMap rule, boolean isCopying) {
        if (!(expression instanceof FunctionExpression call)) {
            return rule.mapLeaf(expression);
        }
        final BoundExpression replacement = rule.replaceCall(call);
        if (replacement != null) {
            return replacement;
        }
        final int mark = rewriteArguments.getPos();
        try {
            final ObjList<BoundExpression> arguments = rewriteArguments.next();
            boolean isChanged = isCopying;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression argument = call.argumentAt(i);
                final BoundExpression mapped = map(argument, rule, isCopying);
                arguments.add(mapped);
                isChanged |= mapped != argument;
            }
            return isChanged ? rule.mapCall(call, arguments) : call;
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
        replacementNodes.clear();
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
     * Returns the expression in place of a call, the call itself to keep it as it is, or null to go on with its
     * arguments.
     */
    @FunctionalInterface
    public interface CallRule {
        BoundExpression replace(FunctionExpression call);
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

    // Replaces the calls a rule replaces.
    private final class CallReplacement extends ExpressionMap {
        private CallRule rule;

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            return leaf;
        }

        @Override
        BoundExpression replaceCall(FunctionExpression call) {
            return rule.replace(call);
        }

        private CallReplacement of(CallRule rule) {
            this.rule = rule;
            return this;
        }
    }

    // Reads each column and outer column the map holds under its mapped id, as a column.
    private final class ColumnRemap extends ExpressionMap {
        private IntIntHashMap columnIds;

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (leaf instanceof ColumnExpression column) {
                final int columnId = columnIds.get(column.getColumnId());
                if (columnId < 0) {
                    return column;
                }
                final ColumnExpression mapped = columns.next().of(columnId, column.getDataType(), column.getPosition(), column.isDirectReference(), column.isCast());
                mapped.copyFoldedSubqueriesFrom(column);
                return mapped;
            }
            if (leaf instanceof OuterColumnExpression outer) {
                final int columnId = columnIds.get(outer.getColumnId());
                if (columnId < 0) {
                    return outer;
                }
                if (isPreservingOuterColumns) {
                    final OuterColumnExpression mapped = outerColumns.next().of(
                            columnId,
                            outer.getDataType(),
                            outer.getPosition(),
                            outer.isSymbolTableStatic()
                    );
                    mapped.copyFoldedSubqueriesFrom(outer);
                    return mapped;
                }
                final ColumnExpression mapped = columns.next().of(columnId, outer.getDataType(), outer.getPosition());
                mapped.copyFoldedSubqueriesFrom(outer);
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
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                return isMoving ? leaf : copyLeaf(leaf);
            }
            final ColumnExpression input = projectionColumn(projection, column.getColumnId(), column.getDataType());
            final boolean isDirectReference = column.isDirectReference() && input.isDirectReference();
            final boolean isCast = column.isCast() || input.isCast();
            if (isMoving && !input.hasFoldedSubqueries() && input.getColumnId() == column.getColumnId()
                    && isDirectReference == column.isDirectReference() && isCast == column.isCast()) {
                return column;
            }
            final ColumnExpression mapped = columns.next().of(input.getColumnId(), column.getDataType(), column.getPosition(), isDirectReference, isCast);
            mapped.copyFoldedSubqueriesFrom(column);
            mapped.copyFoldedSubqueriesFrom(input);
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
        BoundExpression mapCall(FunctionExpression call, ObjList<BoundExpression> arguments) {
            return substituted(call, arguments);
        }

        @Override
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                return leaf;
            }
            final int index = projection.getOutput().getColumnIndexById(column.getColumnId());
            if (index < 0) {
                return leaf;
            }
            final BoundExpression projected = projection.getExpressions().getQuick(index);
            if (projected instanceof ColumnExpression projectedColumn) {
                final ColumnExpression mapped = columns.next().of(projectedColumn.getColumnId(), column.getDataType(), column.getPosition(),
                        column.isDirectReference() && projectedColumn.isDirectReference(), column.isCast() || projectedColumn.isCast());
                mapped.copyFoldedSubqueriesFrom(column);
                mapped.copyFoldedSubqueriesFrom(projectedColumn);
                return mapped;
            }
            final BoundExpression mapped = copy(projected);
            if (mapped instanceof FunctionExpression function && TimestampOffsetFunctionFactory.of(function) != null) {
                function.markProjectedOffset();
            }
            mapped.copyFoldedSubqueriesFrom(column);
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
        BoundExpression mapLeaf(BoundExpression leaf) {
            if (!(leaf instanceof ColumnExpression column)) {
                return copyLeaf(leaf);
            }
            final int columnId = columnIds.get(column.getColumnId());
            if (columnId < 0) {
                throw new IllegalArgumentException("column outside the column map");
            }
            final ColumnExpression mapped = columns.next().of(columnId, column.getDataType(), column.getPosition(), column.isDirectReference(), column.isCast());
            mapped.copyFoldedSubqueriesFrom(column);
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
            if (isReplacementPlaced || column.hasFoldedSubqueries()) {
                final BoundExpression copied = copy(replacement);
                copied.copyFoldedSubqueriesFrom(column);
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
