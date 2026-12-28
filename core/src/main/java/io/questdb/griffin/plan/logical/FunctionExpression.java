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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.Trimmable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Published calls retain descriptions only; executable roots have a separate owner.
 * <p>
 * An AND holds every conjunct of its conjunction as an argument of its own, see {@link #ofConjunction}, so a
 * conjunction nests no deeper the more conjuncts it has. An AND inside another expression, and one that a rewrite puts
 * in place of a conjunct, can still be an argument of an AND.
 */
public final class FunctionExpression extends BoundExpression {
    public static final ObjectFactory<FunctionExpression> FACTORY = FunctionExpression::new;
    private final IntList ownArgumentPositions = new IntList();
    private final ObjList<BoundExpression> ownArguments;
    private RequirementFact administrativeFact;
    private int argumentCount;
    // the first argumentCount elements are the arguments, the others those of a conjunction that extends this one
    private IntList argumentPositions = ownArgumentPositions;
    private ObjList<BoundExpression> arguments;
    private boolean isConversion;
    private boolean isOrderIdentity;
    private boolean isPolicyPredicate;
    private boolean isProjectedOffset;
    private boolean isSetOperation;
    private int orderArgumentIndex = -1;
    private FunctionFactoryDescriptor overload;
    private int timestampArgumentIndex = -1;
    private @Nullable String unsupportedInterpolationFunction;

    public FunctionExpression() {
        this(new ObjList<>());
    }

    @TestOnly
    public FunctionExpression(ObjList<BoundExpression> arguments) {
        this.ownArguments = arguments;
        this.arguments = arguments;
    }

    public BoundExpression argumentAt(int index) {
        assert index < argumentCount;
        return arguments.getQuick(index);
    }

    @Override
    public void clear() {
        super.clear();
        ownArgumentPositions.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        ownArguments.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        argumentPositions = ownArgumentPositions;
        arguments = ownArguments;
        argumentCount = 0;
        overload = null;
        administrativeFact = null;
        isConversion = false;
        unsupportedInterpolationFunction = null;
        isPolicyPredicate = false;
        isSetOperation = false;
        isProjectedOffset = false;
        orderArgumentIndex = -1;
        isOrderIdentity = false;
        timestampArgumentIndex = -1;
    }

    /**
     * The fact of the call when its factory needs the Enterprise security context of the caller, or null, see
     * {@link io.questdb.griffin.SqlExecutionRequirements#REQUIRES_ENTERPRISE_SECURITY_CONTEXT}. Binding admits such a
     * call in a sub-query nested in a view's PIVOT IN subquery, and code generation rejects it where it builds the
     * call while it generates that subquery, see {@link RequirementFact#firstAdministrative}. A copy of the call keeps
     * the fact.
     */
    public RequirementFact getAdministrativeFact() {
        return administrativeFact;
    }

    public int getArgumentCount() {
        return argumentCount;
    }

    public int getArgumentPosition(int index) {
        assert index < argumentCount;
        return argumentPositions.getQuick(index);
    }

    /**
     * The positions of the arguments, see {@link #getArgumentPosition}. Callers must not modify the list.
     */
    public IntList getArgumentPositions() {
        if (argumentPositions.size() == argumentCount) {
            return argumentPositions;
        }
        final IntList positions = new IntList(argumentCount);
        for (int i = 0; i < argumentCount; i++) {
            positions.add(argumentPositions.getQuick(i));
        }
        return positions;
    }

    /**
     * The arguments of the call. Callers must not modify the list.
     */
    public ObjList<BoundExpression> getArguments() {
        if (arguments.size() == argumentCount) {
            return arguments;
        }
        final ObjList<BoundExpression> list = new ObjList<>(argumentCount);
        list.addAll(arguments, 0, argumentCount);
        return list;
    }

    /**
     * The binary comparison the call computes, as its overload declares it, see
     * {@link FunctionFactoryDescriptor#getComparisonOperator()}; null for any other call.
     */
    public ComparisonOperator getComparisonOperator() {
        return overload.getComparisonOperator();
    }

    /**
     * The value the aggregate reports over a group of no rows, as its factory declares it.
     */
    public FunctionFactory.EmptyGroupValue getEmptyGroupValue() {
        return overload.getFactory().getEmptyGroupValue();
    }

    /**
     * What the selected aggregate implementation returns over no input rows.
     */
    public FunctionFactory.EmptyInputResult getEmptyInputResult() {
        return overload.getEmptyInputResult();
    }

    /**
     * The row of a group whose argument the aggregate reports over rows ascending by the argument, as its factory
     * declares it.
     */
    public FunctionFactory.EndpointRow getEndpointRow() {
        return overload.getFactory().getEndpointRow();
    }

    /**
     * The SQL intrinsic the selected implementation declares, or an empty string for an opaque call.
     */
    public String getIntrinsicName() {
        return overload.isIntrinsic() ? overload.getName() : "";
    }
    public String getName() {
        return overload.getName();
    }


    /**
     * The argument whose order the values of the call keep, -1 for none: they never decrease as it grows while every
     * other argument stays the same, or the call is that argument itself, see {@link #isOrderIdentity}, as the factory
     * declares it, see {@link io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory}.
     */
    public int getOrderArgumentIndex() {
        return orderArgumentIndex;
    }

    public FunctionFactoryDescriptor getOverload() {
        return overload;
    }

    /**
     * The match the call tests between its first argument and its second, as its factory declares it, see
     * {@link FunctionFactory#getPatternMatch()}.
     */
    public FunctionFactory.PatternMatch getPatternMatch() {
        return overload.getFactory().getPatternMatch();
    }

    /**
     * The argument the function built for the call reads its timestamp from, -1 when that function is no monotonic
     * timestamp function, as the factory declares it, see
     * {@link io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory#getTimestampArgumentIndex}.
     */
    public int getTimestampArgumentIndex() {
        return timestampArgumentIndex;
    }

    /**
     * How the values of the aggregate over consecutive parts of a group merge, as its factory declares it.
     */
    public FunctionFactory.PartialMerge getPartialMerge() {
        return overload.getFactory().getPartialMerge();
    }

    public String getSignature() {
        return overload.getFactory().getSignature();
    }

    /** The prepared function named by a single LINEAR fill's cursor-open error, if any. */
    public @Nullable String getUnsupportedInterpolationFunction() {
        return unsupportedInterpolationFunction;
    }

    public boolean isAggregate() {
        return overload.getFactory().isGroupBy();
    }

    public boolean isAnd() {
        return overload.isAnd();
    }

    /**
     * Whether the overload of the call is a cast, see {@link FunctionFactoryDescriptor#isCast()}, whether the query
     * spells it or the resolver inserted it as a conversion, see {@link #isConversion()}.
     */
    public boolean isCast() {
        return overload.isCast();
    }

    public boolean isEquality() {
        return overload.isEquality();
    }

    /**
     * Whether the call holds when its first argument matches any other, as IN does, see
     * {@link io.questdb.griffin.FunctionFactory#isMembershipTest()}.
     */
    public boolean isMembershipTest() {
        return overload.getFactory().isMembershipTest();
    }

    public boolean isNot() {
        return overload.isNot();
    }

    /**
     * Whether the call is NULL whenever an argument is NULL, as its factory declares it, see
     * {@link FunctionFactory#isNullPropagating()}.
     */
    public boolean isNullPropagating() {
        return overload.getFactory().isNullPropagating();
    }

    public boolean isOr() {
        return overload.isOr();
    }

    /**
     * A conversion the resolver or a rewrite inserted for an argument of the call above it: an implicit cast or the
     * conversion of temporal text, see {@link #ofConversion}. The call decided it for the types of its own
     * arguments, so a call bound again over other arguments decides it again from the argument it converts.
     */
    public boolean isConversion() {
        return isConversion;
    }

    /**
     * True when the function built for the call is its order argument itself, see {@link #getOrderArgumentIndex}, as
     * the factory declares it.
     */
    public boolean isOrderIdentity() {
        return isOrderIdentity;
    }

    /**
     * A call an EXPIRE ROWS policy states rather than the query. DDL validated the policy, which compares its operands
     * as its text says, so what a query's own predicate may not compare still reads here.
     */
    public boolean isPolicyPredicate() {
        return isPolicyPredicate;
    }

    /**
     * A projected timestamp offset pushed below its projection. Interval extraction inverts it by
     * shifting the intervals of the predicate over its input.
     */
    public boolean isProjectedOffset() {
        return isProjectedOffset;
    }

    /**
     * Whether the call counts every row of its group, as its overload declares it, see
     * {@link FunctionFactoryDescriptor#isRowCount()}.
     */
    public boolean isRowCount() {
        return overload.isRowCount();
    }

    /**
     * An IN parsed without parentheses, whose right operand is a single value or interval rather than a list.
     */
    public boolean isSetOperation() {
        return isSetOperation;
    }

    /**
     * Whether the window or aggregate function of the call returns the keys of a static symbol table, as the
     * function built for the call reports it, see {@link BoundExpression#STATIC_SYMBOL_TABLE}.
     */
    public boolean isSymbolTableStatic() {
        return (getFunctionFlags() & STATIC_SYMBOL_TABLE) != 0;
    }

    public boolean isWindow() {
        return overload.getFactory().isWindow();
    }

    public FunctionExpression markPolicyPredicate() {
        isPolicyPredicate = true;
        return this;
    }

    public FunctionExpression markProjectedOffset() {
        isProjectedOffset = true;
        return this;
    }

    public void markSetOperation() {
        isSetOperation = true;
    }

    public FunctionExpression of(FunctionExpression expression, int position) {
        of(expression.overload, expression.getArguments(), expression.getArgumentPositions(),
                expression.getDataType(), expression.getFunctionFlags(), position);
        copyFacts(expression);
        timestampArgumentIndex = expression.timestampArgumentIndex;
        orderArgumentIndex = expression.orderArgumentIndex;
        isOrderIdentity = expression.isOrderIdentity;
        return this;
    }

    public FunctionExpression ofWithFlags(FunctionExpression expression, int functionFlags) {
        of(expression.overload, expression.getArguments(), expression.getArgumentPositions(),
                expression.getDataType(), functionFlags, expression.getPosition());
        copyFacts(expression);
        copyFoldedSubqueriesFrom(expression);
        timestampArgumentIndex = expression.timestampArgumentIndex;
        orderArgumentIndex = expression.orderArgumentIndex;
        isOrderIdentity = expression.isOrderIdentity;
        return this;
    }

    /**
     * The call over other arguments; the order facts, which depend on the arguments, stay unrecorded, see
     * {@link #setOrderFacts}.
     */
    public FunctionExpression of(FunctionExpression expression, ObjList<BoundExpression> arguments, int functionFlags) {
        of(expression.overload, arguments, expression.getArgumentPositions(),
                expression.getDataType(), functionFlags, expression.getPosition());
        copyFacts(expression);
        return this;
    }

    public FunctionExpression of(
            FunctionFactoryDescriptor overload,
            ObjList<BoundExpression> arguments,
            IntList argumentPositions,
            int dataType,
            int functionFlags,
            int position
    ) {
        configure(dataType, position, functionFlags);
        this.overload = overload;
        this.arguments.addAll(arguments);
        this.argumentPositions.addAll(argumentPositions);
        argumentCount = this.arguments.size();
        return this;
    }

    /**
     * The conjunction of the two sides by {@code conjunction}, the overload of AND or of the eager AND, see
     * {@link io.questdb.griffin.engine.functions.bool.EagerAndFunctionFactory}: the conjuncts of the left side and then
     * those of the right one, where a side that is itself a call of the overload stands for its arguments and passes
     * its folded sub-queries on. Neither side changes. The call extends the argument lists of the left side rather than
     * copying them while no other conjunction has, so that conjuncts combined one at a time take linear time and room.
     */
    public FunctionExpression ofConjunction(
            FunctionFactoryDescriptor conjunction,
            BoundExpression left,
            BoundExpression right,
            int functionFlags,
            int position
    ) {
        configure(ColumnType.BOOLEAN, position, functionFlags);
        overload = conjunction;
        if (left instanceof FunctionExpression call && call.overload == conjunction && call.arguments.size() == call.argumentCount) {
            arguments = call.arguments;
            argumentPositions = call.argumentPositions;
            copyFoldedSubqueriesFrom(call);
        } else {
            addConjuncts(left);
        }
        addConjuncts(right);
        argumentCount = arguments.size();
        return this;
    }

    /**
     * The conversion of {@code argument} to the type of {@code type}, which the resolver inserted for an argument of
     * the call above it, see {@link #isConversion}: the call of {@code conversion} over the argument and the type,
     * both at {@code position}. The function of a conversion reports the flags of the argument it converts as its own.
     */
    public FunctionExpression ofConversion(FunctionFactoryDescriptor conversion, BoundExpression argument, TypeExpression type, int position) {
        configure(type.getDataType(), position, argument.getFunctionFlags());
        overload = conversion;
        arguments.add(argument);
        arguments.add(type);
        argumentPositions.add(position);
        argumentPositions.add(position);
        argumentCount = 2;
        isConversion = true;
        return this;
    }

    public FunctionExpression ofFiltered(FunctionExpression aggregate, FunctionFactoryDescriptor filtered, BoundExpression predicate) {
        final int predFlags = predicate.getFunctionFlags();
        int flags = aggregate.getFunctionFlags()
                & ~(CONSTANT | EARLY_EXIT | SELF_CONTAINED_STATE | BATCH_COMPUTATION
                | HASH_JOIN_FUSIBLE | VECTOR_AGGREGATE | ORDER_SENSITIVE_ACCUMULATION);
        if ((predFlags & (CONSTANT | RUNTIME_CONSTANT)) == 0) {
            flags &= ~RUNTIME_CONSTANT;
        }
        if ((predFlags & STABLE_WITHIN_EXECUTION) == 0) {
            flags &= ~STABLE_WITHIN_EXECUTION;
        }
        flags |= predFlags & (NON_DETERMINISTIC | RANDOM | NO_RANDOM_ACCESS | NO_PARALLELISM | SERIAL);
        if ((flags & NO_PARALLELISM) != 0) {
            flags &= ~ORDER_SENSITIVE_MERGE;
        }
        of(filtered, aggregate.getArguments(), aggregate.getArgumentPositions(), aggregate.getDataType(),
                flags, aggregate.getPosition());
        arguments.add(predicate);
        argumentPositions.add(predicate.getPosition());
        argumentCount = arguments.size();
        return this;
    }
    public FunctionExpression ofProjectedOffset(FunctionExpression expression) {
        of(expression, expression.getPosition());
        isProjectedOffset = true;
        return this;
    }
    /**
     * Records that the call needs the Enterprise security context of the caller, see {@link #getAdministrativeFact()};
     * null records that it does not.
     */
    public FunctionExpression setAdministrativeFact(RequirementFact fact) {
        administrativeFact = fact;
        return this;
    }

    /**
     * Records what the factory declares of the order of the call over its arguments, see
     * {@link #getTimestampArgumentIndex}, {@link #getOrderArgumentIndex} and {@link #isOrderIdentity}; the binder and
     * the rewriter record them through
     * {@link io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory#recordOrderFacts} for every call they
     * describe.
     */
    public void setOrderFacts(int timestampArgumentIndex, int orderArgumentIndex, boolean isOrderIdentity) {
        assert orderArgumentIndex == -1 || orderArgumentIndex == timestampArgumentIndex;
        assert !isOrderIdentity || orderArgumentIndex >= 0;
        this.timestampArgumentIndex = timestampArgumentIndex;
        this.orderArgumentIndex = orderArgumentIndex;
        this.isOrderIdentity = isOrderIdentity;
    }

    public void setUnsupportedInterpolationFunction(String functionName) {
        this.unsupportedInterpolationFunction = functionName;
    }

    /**
     * The bound aggregate beneath its FILTER predicates, which follow its arguments from inner to outer.
     */
    public FunctionExpression withoutAggregateFilters() {
        if (!(overload.getImplementation() instanceof FilteredAggregateFactory)) {
            return this;
        }
        final FunctionExpression base = new FunctionExpression().of(this, getPosition());
        while (base.overload.getImplementation() instanceof FilteredAggregateFactory filter) {
            base.overload = filter.getBase();
            base.arguments.setPos(base.arguments.size() - 1);
            base.argumentPositions.setPos(base.argumentPositions.size() - 1);
            base.argumentCount = base.arguments.size();
        }
        return base;
    }

    private void addConjuncts(BoundExpression side) {
        if (side instanceof FunctionExpression call && call.overload == overload) {
            for (int i = 0, n = call.argumentCount; i < n; i++) {
                arguments.add(call.arguments.getQuick(i));
                argumentPositions.add(call.argumentPositions.getQuick(i));
            }
            copyFoldedSubqueriesFrom(call);
        } else {
            arguments.add(side);
            argumentPositions.add(side.getPosition());
        }
    }

    private void copyFacts(FunctionExpression expression) {
        administrativeFact = expression.administrativeFact;
        isConversion = expression.isConversion;
        isPolicyPredicate = expression.isPolicyPredicate;
        isSetOperation = expression.isSetOperation;
        isProjectedOffset = expression.isProjectedOffset;
        unsupportedInterpolationFunction = expression.unsupportedInterpolationFunction;
    }
}
