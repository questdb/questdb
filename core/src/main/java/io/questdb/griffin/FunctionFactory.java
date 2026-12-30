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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

public interface FunctionFactory {
    /**
     * What the group by function the factory builds returns over no input rows. A plan that has to produce that value
     * without running the function, such as a correlated scalar sub-query for an outer row that no inner row matches,
     * reads it here; for {@link EmptyInputResult#UNKNOWN} the plan runs the function over the empty group instead.
     * Built-in factories declare this in {@link BuiltinFunctionLowerings} by exact class so subclasses do not inherit
     * the parent's claim; custom factories may override this method, see
     * {@link FunctionFactoryDescriptor#getEmptyInputResult()}.
     *
     * @return the result of the group by function over no rows
     */
    default EmptyInputResult getEmptyInputResult() {
        return EmptyInputResult.UNKNOWN;
    }

    /**
     * Returns the built-in aggregate lowering family for a custom factory, or {@code null} when none is declared.
     * Built-in factories register their family in {@link BuiltinFunctionLowerings} rather than overriding this method
     * so subclasses do not inherit a parent's kernel binding.
     */
    default @Nullable AggregateLowering.Family getAggregateLowering() {
        return null;
    }

    /**
     * Returns the scalar lowering operation for a custom factory, or {@code null} when none is declared.
     * Built-in factories register their operation in {@link BuiltinFunctionLowerings} rather than overriding this
     * method so subclasses do not inherit a parent's kernel binding.
     */
    default @Nullable ScalarLowering.Operation getScalarLowering() {
        return null;
    }

    /**
     * Returns the window lowering family for a custom factory, or {@code null} when none is declared.
     * Built-in factories register their family in {@link BuiltinFunctionLowerings} rather than overriding this method
     * so subclasses do not inherit a parent's kernel binding.
     */
    default @Nullable WindowLowering.Family getWindowLowering() {
        return null;
    }

    /**
     * Returns true when a custom aggregate factory vouches for built-in SQL aggregate semantics that the optimiser
     * can rewrite. Built-in factories register this in {@link BuiltinFunctionLowerings}.
     */
    default boolean isAggregateIntrinsic() {
        return false;
    }

    /**
     * Validates bound arguments and optionally simplifies a call whose constant arguments determine
     * the result (such as NULL propagation, boolean short-circuiting, or identity replacement).
     * Must not mutate {@code args} or {@code argPositions}. Returns {@code null} to keep the call
     * as a {@link io.questdb.griffin.plan.logical.FunctionExpression}, or returns a replacement
     * {@link BoundExpression}.
     */
    default @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return null;
    }

    /**
     * Validates a window call against {@code windowContext} and its bound arguments without
     * constructing a {@link io.questdb.griffin.engine.window.WindowFunction}, and returns the
     * window-specific {@link BoundExpression} flags ({@link BoundExpression#MULTI_PASS},
     * {@link BoundExpression#ROW_SELECTING}, {@link BoundExpression#STATIC_SYMBOL_TABLE},
     * {@link BoundExpression#NO_PARALLELISM}), and {@link BoundExpression#NON_DETERMINISTIC} with
     * {@link BoundExpression#RANDOM} for a call whose arguments make it return random values.
     */
    default int bindWindow(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        return isRowSelecting() ? BoundExpression.ROW_SELECTING : 0;
    }

    /**
     * The value of a call over arguments of which the optimiser knows only the {@link NullValue} each holds on a row
     * whose every column they read is NULL, or {@link NullValue#UNKNOWN} when the value depends on more than that. A
     * NULL-propagating function, see {@link #isNullPropagating()}, returns NULL when any argument is NULL; a factory
     * that declares a family of comparisons or predicates takes the rule of the family, see
     * {@link io.questdb.griffin.engine.functions.EqualityFunctionFactory},
     * {@link io.questdb.griffin.engine.functions.OrderingFunctionFactory},
     * {@link io.questdb.griffin.engine.functions.MembershipFunctionFactory} and
     * {@link io.questdb.griffin.engine.functions.NullRejectingFunctionFactory}; every other factory declares nothing
     * unless it overrides this. The optimiser decides from it whether a filter drops the rows a join NULL-extends.
     *
     * @param args      the bound arguments of the call, which the factory may reorder only while it runs
     * @param argValues the {@link NullValue} of each argument, in the order of {@code args}
     */
    default int getNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return isNullPropagating() && NullValue.isAnyNull(argValues) ? NullValue.NULL : NullValue.UNKNOWN;
    }

    /**
     * The value of the negation of a call of a boolean function, see
     * {@link io.questdb.griffin.engine.functions.NegatingFunctionFactory}, over arguments of the {@link NullValue}
     * values: the negation of {@link #getNullArgumentValue} unless the negated function treats NULL on its own, as a
     * comparison for order does, see {@link io.questdb.griffin.engine.functions.OrderingFunctionFactory}.
     */
    default int getNegatedNullArgumentValue(@Transient ObjList<BoundExpression> args, @Transient IntList argValues) {
        return NullValue.not(getNullArgumentValue(args, argValues));
    }

    /**
     * Returns the {@link BoundExpression} aggregate capability flags for a group-by factory.
     */
    default int getGroupByFlags(
            @Transient ObjList<BoundExpression> args,
            BindCallContext bindContext
    ) {
        return BoundExpression.SCALAR_STATE | (supportsParallelism() ? 0 : BoundExpression.NO_PARALLELISM);
    }

    /**
     * Returns the {@link GroupByFunction} SAMPLE BY FILL support bitmask for this group-by factory.
     */
    default int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_NONE;
    }

    /**
     * Returns true when this group-by factory supports parallel execution regardless of whether
     * its arguments report {@link BoundExpression#NO_PARALLELISM}.
     */
    default boolean ignoresArgParallelism() {
        return false;
    }

    /**
     * Returns true when the function the factory builds returns the hour of the day, 0 to 23, of its only argument, a
     * TIMESTAMP, as hour() does. A vector GROUP BY keyed on such a call over a timestamp column computes the hour
     * itself, see {@link io.questdb.griffin.plan.logical.PlanToFactoryRules#vectorKey}.
     */
    default boolean isHourOfDay() {
        return false;
    }

    /**
     * Returns true when the function built by this factory is non-deterministic.
     */
    default boolean isNonDeterministic() {
        return isRandom();
    }

    /**
     * Returns true when the function built by this factory returns random values.
     */
    default boolean isRandom() {
        return false;
    }

    /**
     * Returns true when the window function built by this factory selects rows via a boolean keep flag.
     */
    default boolean isRowSelecting() {
        return false;
    }

    /**
     * Returns true when the function built by this factory returns the same value for identical
     * inputs within a single query execution.
     */
    default boolean isStableWithinExecution() {
        return !isNonDeterministic() || isRuntimeConstant();
    }

    /**
     * Resolves the result type of a call from its bound arguments (types and constant values)
     * without constructing a {@link Function}. The default extracts argument types into
     * {@code bindContext.getScratchArgTypes()} and delegates to {@link #getResultType(IntList)}.
     */
    default int resolveResultType(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (isCursor()) {
            return ColumnType.CURSOR;
        }
        final IntList argTypes = bindContext.getScratchArgTypes();
        argTypes.clear();
        if (args != null) {
            for (int i = 0, n = args.size(); i < n; i++) {
                argTypes.add(args.getQuick(i).getDataType());
            }
        }
        return getResultType(argTypes);
    }

    /**
     * Returns true when the function built by this factory supports parallel execution (subject to
     * SYMBOL return type and argument parallelism propagation).
     */
    default boolean supportsParallelism() {
        return true;
    }

    /**
     * Returns true when the function built by this factory supports random access to records.
     */
    default boolean supportsRandomAccess() {
        return true;
    }

    /**
     * The value the group by function the factory builds reports over a group of no rows. The planner reads it where
     * a rewrite loses the empty group: an outer row a decorrelated LATERAL matches no row of, an absent PIVOT cell,
     * a WINDOW JOIN whose filter is constant false. Every function the factory builds agrees with it, see
     * {@link io.questdb.griffin.engine.functions.GroupByFunction#hasNonNullEmptyValue()}.
     *
     * @return the value of the group by function over no rows
     */
    default EmptyGroupValue getEmptyGroupValue() {
        return EmptyGroupValue.NULL;
    }

    /**
     * The argument a comparison of TIMESTAMP or DATE values compares argument {@code index} with, or -1 when the call
     * compares that argument with no such operand, as any call other than a comparison or BETWEEN. Text, and a value
     * finer than the operand, reaches the comparison at the operand's precision, read as {@link #getTemporalReading}
     * says: the binder reads a constant so where it binds the call, and the conversion of any other text, which
     * {@link FunctionResolver#convertTemporalText} decides for the binder, for a rewrite of a bound call, see
     * {@link io.questdb.griffin.plan.logical.BoundExpressionRewriter}, and for a caller that builds the call itself,
     * reads it so, once or on every row.
     */
    default int getComparedTimestampIndex(int index) {
        return -1;
    }

    /**
     * How the constness of a call of the scalar function the factory builds follows from the constness of its
     * arguments, see {@link Constness}. Every function the factory builds is exactly as constant as its declaration
     * says of the arguments it receives: a factory that folds its call to a constant declares the constness that
     * folds, and a function that reads its arguments' state once per execution reports itself runtime constant. A rewrite that puts a
     * constant or a runtime constant in place of an argument of a bound call reads it, see
     * {@link io.questdb.griffin.plan.logical.BoundExpressionRewriter}, and plan paranoia checks it against every
     * function built for a call. The default follows the arguments, or, for a factory that builds runtime-constant
     * functions, see {@link #isRuntimeConstant}, holds the call runtime constant over them; a random or stateful
     * function, and one whose value changes from row to row by itself, declares {@link Constness#ROW}.
     */
    default Constness getConstness() {
        return isRuntimeConstant() ? Constness.RUNTIME_CONSTANT : Constness.ARGUMENTS;
    }

    /**
     * Argument-sensitive constness override for factories whose result constness depends on the bound argument
     * values or shape, such as timestamp {@code IN} with date-variable tick expressions. The constness follows from the
     * arguments the function reads, see {@link #markDiscardedArguments}.
     */
    default Constness getConstness(@Transient ObjList<BoundExpression> args) {
        return getConstness();
    }

    /**
     * The row of a group whose argument the group by function the factory builds reports, when the rows of the group
     * ascend by its only argument and hold no NULL in it. The planner answers such a function from that row alone, e.g.
     * min() or first() of the designated timestamp from the first row of a table scan, max() or last() from the last.
     *
     * @return the row the group by function reads its value from, or {@link EndpointRow#NONE}
     */
    default EndpointRow getEndpointRow() {
        return EndpointRow.NONE;
    }

    default int getExecutionRequirements() {
        return SqlExecutionRequirements.NONE;
    }

    /**
     * How the value of the group by function the factory builds depends on the order of its input rows.
     *
     * @return the order dependence of the group by function
     */
    default OrderDependence getOrderDependence() {
        return OrderDependence.NONE;
    }

    /**
     * How the values of the group by function the factory builds over consecutive parts of a group combine into its
     * value over the whole group. A PIVOT over a WINDOW JOIN merges the window values of the rows of each cell by it.
     *
     * @return how the values over the parts of a group merge, or {@link PartialMerge#NONE} when they do not
     */
    default PartialMerge getPartialMerge() {
        return PartialMerge.NONE;
    }

    /**
     * The factory of the calls an EXPIRE ROWS policy states: the binder selects it in place of this factory while it
     * binds a policy, and records it as the overload of the call. Every read of a materialized view applies its policy,
     * so a factory whose function parses the text of an argument itself returns one whose function reads text that
     * spells no value as NULL text, without throwing, and reads any other text as this factory's function does; any
     * other factory returns itself. A policy converts the text a parameter of another type receives through a
     * conversion the bound tree records instead, see {@link FunctionResolver#convertPolicyTextBound}.
     */
    default FunctionFactory getPolicyVariant() throws SqlException {
        return this;
    }

    /**
     * The type of the function {@link #newInstance} returns for arguments of the given resolved types, known without
     * building it. It must hold for every argument of these types, constant or not; {@link ColumnType#UNDEFINED}
     * means only the built function knows its type, e.g. when the type depends on an argument's value. A factory
     * that {@link #isBoolean() returns booleans} declares BOOLEAN.
     *
     * @param argTypes resolved argument types, after implicit casts, in call order
     * @return the result type, or {@link ColumnType#UNDEFINED} when it is not known statically
     */
    default int getResultType(@Transient IntList argTypes) {
        return isBoolean() ? ColumnType.BOOLEAN : ColumnType.UNDEFINED;
    }

    /**
     * Function signature in a form of "name(type...)". Name is a literal that does not
     * start with number and contains no control characters, which can be confused with
     * SQL language punctuation. Control characters include but not limited to:
     * ',', '(', ')', '*', '/', '%', '+', '-', '='.
     * <p>
     * Argument types are represented by single character from this table:
     * <ul>
     * <li>A = char</li>
     * <li>B = byte</li>
     * <li>C = cursor</li>
     * <li>D = double</li>
     * <li>E = short</li>
     * <li>F = float</li>
     * <li>G = GeoHash</li>
     * <li>H = long256</li>
     * <li>I = int</li>
     * <li>J = long128</li>
     * <li>K = symbol</li>
     * <li>L = long</li>
     * <li>M = date</li>
     * <li>N = timestamp</li>
     * <li>o = NULL - this type is used in cast()</li>
     * <li>p = REGCLASS - this type is used in cast()</li>
     * <li>q = REGPROCEDURE - this type is used in cast()</li>
     * <li>R = record</li>
     * <li>S = string</li>
     * <li>T = boolean</li>
     * <li>U = binary</li>
     * <li>V = variable argument list</li>
     * <li>W = string array</li>
     * <li>X = ipv4</li>
     * <li>Z = uuid</li>
     * <li>Ø(ø) = varchar</li>
     * <li>Δ(δ) = interval</li>
     * <li>Ξ(ξ) = decimal</li>
     * </ul>
     * <p>
     * Lower-case letters will require arguments to be constant expressions. Upper-case letters allow both constant and
     * non-constant expressions.
     *
     * @return signature, for example "substr(SII)"
     * @see Function#isConstant()
     */
    String getSignature();

    /**
     * How the function the factory builds over these arguments reads the first, a SYMBOL, see {@link SymbolRead}. The
     * binder binds a call over the text of a SYMBOL, see {@link #isSymbolText()}, over the SYMBOL itself where the
     * overload it then selects reads the SYMBOL as its text and returns the type the text's overload returns, see
     * {@link FunctionResolver#resolveCastOrOverload}: the function compares the SYMBOL's keys where the text would add
     * the hashing of each row's value. Only the types and the constness of the arguments are read.
     */
    default SymbolRead getSymbolReadBound(@Transient ObjList<BoundExpression> args) {
        return SymbolRead.NONE;
    }

    /**
     * How a comparison reads argument {@code index} when it spells an instant finer than the operand the call compares
     * it with, see {@link #getComparedTimestampIndex}; it reads only an argument the call compares. An argument reads as
     * itself, as {@code =} and {@code !=} read it, unless the comparison declares otherwise.
     */
    default TemporalReading getTemporalReading(int index) {
        return TemporalReading.EXACT;
    }

    /**
     * How the value of the call depends on the precision of its TIMESTAMP argument, so a filter over a set column
     * whose branches differ in precision may make the call at each branch's precision when it does not depend on it,
     * see {@code BranchPrecisionRewrite}. A factory whose answer depends on a constant unit reads the unit from the
     * bound first argument, as the characters of a text or CHAR constant
     * ({@link io.questdb.griffin.plan.logical.ConstantExpression#getChars()}), and answers
     * {@link TimestampPrecisionUse#DEPENDENT} for any other argument. The default answers
     * {@link TimestampPrecisionUse#DEPENDENT}.
     *
     * @param firstArgument the call's first argument, never modified
     */
    default TimestampPrecisionUse getTimestampPrecisionUse(BoundExpression firstArgument) {
        return TimestampPrecisionUse.DEPENDENT;
    }

    /**
     * Whether the group by function the factory builds reads its argument, through its getter, for every row it
     * aggregates, whatever the state of the group, so a plan may compute the argument for all rows of a batch before
     * the function reads it. Built-in factories declare this in {@link BuiltinFunctionLowerings} by exact class so
     * subclasses do not inherit the parent's claim; custom factories may override this method, see
     * {@link FunctionFactoryDescriptor#isArgumentReadForEveryRow()}.
     *
     * @return true when the group by function reads its argument for every row
     */
    default boolean isArgumentReadForEveryRow() {
        return false;
    }

    /**
     * Whether the function the factory builds ignores its arguments, as an empty catalogue cursor function such as
     * {@code information_schema._pg_expandarray(V)} does, and a scalar function whose value no argument decides, such
     * as {@code format_type(II)}. The binder takes no flag for the call from its arguments. Inside a SELECT-list cursor call, a call
     * whose overloads all declare this, the cursor call itself included, accepts a column of the SELECT's input as its
     * argument, as a typed NULL constant, because the planner joins the cursor call once rather than per row and the
     * factory discards its arguments.
     *
     * @return true when the factory ignores its arguments
     */
    default boolean isArgumentIgnoring() {
        return false;
    }

    /**
     * Whether the group by function the factory builds sums its only argument over the rows of a group that hold no
     * NULL in it. The sum of {@code c * k}, {@code c + k} or {@code c - k} then follows from the sum and the count of
     * {@code c}, so the planner computes several such sums from one.
     *
     * @return true when the group by function is the sum of its argument
     */
    default boolean isArgumentSum() {
        return false;
    }

    /**
     * Returns true if the function returns a boolean type.
     *
     * @return true if the function returns a boolean type
     */
    default boolean isBoolean() {
        return false;
    }

    /**
     * Returns true if the function returns a cursor.
     *
     * @return true if the function returns a cursor
     */
    default boolean isCursor() {
        return false;
    }

    /**
     * Whether the function the factory builds for the arguments may fail on some value of an argument, past the
     * conversion of the argument to the type its parameter reads, which {@link NullValue#ofArgument} models: decimal
     * arithmetic fails on an overflow and on a division by zero. The optimiser evaluates such a call over the columns of
     * a join input on no row that the query does not evaluate it on. A call that reads constant or runtime-constant text
     * once, when its cursor opens, fails in every execution or in none, whatever rows it reads, so that text alone does
     * not make it fallible. The answer holds for arguments {@link #newInstance} accepts. The default answers false.
     *
     * @param args the bound arguments of the call
     * @return true when a value of an argument may fail the call
     */
    default boolean isFallible(@Transient ObjList<BoundExpression> args) {
        return false;
    }

    /**
     * Returns true if the function reads its cursor arguments as the page frames of their scans rather than as rows,
     * so that the batch engine scans them through mapped pages, which explicit reads of the column files lack.
     *
     * @return true if the function reads the page frames of its sub-queries
     */
    default boolean isCursorArgumentReadAsPageFrames() {
        return false;
    }

    /**
     * Returns true if the function is a group by function.
     *
     * @return true if the function is a group by function
     */
    default boolean isGroupBy() {
        return false;
    }

    /**
     * Returns true if a call of the function searches the intervals that text after its TIMESTAMP, TIMESTAMP_NS or DATE
     * key spells: the only element, of STRING or VARCHAR type, as {@code ts IN '2024-01'} does, or a text element of a
     * list that spells no instant, as {@code '2024-03#Mon'} in {@code ts IN ('2024-03#Mon', '2024-05-01')} does, see
     * {@link io.questdb.griffin.model.IntervalSearch#isSingleIntervalText}. The binder parses constant text once, see
     * {@link io.questdb.griffin.model.IntervalSearch}, and the function reads runtime text by the same rule.
     *
     * @return true if a call of the function searches the intervals of its text
     */
    default boolean isIntervalSearch() {
        return false;
    }

    /**
     * Returns true if a call of the function holds when its first argument matches any of its other arguments, as IN
     * does: equals one, or lies in one that is an interval. An argument compared with a TIMESTAMP or DATE first argument,
     * see {@link #getComparedTimestampIndex}, that spells an instant no value of the first argument equals matches no
     * row, so the binder drops it from the call, where a comparison of two values compares it as a distinct value; a
     * call left with no argument that can match holds for no row.
     *
     * @return true if a call of the function holds when its first argument matches any other
     */
    default boolean isMembershipTest() {
        return false;
    }

    /**
     * Whether the group by or window function the factory builds counts the rows in which no argument is NULL, as
     * count() does. A call without arguments counts every row of its group, which the planner answers without reading
     * the rows, see {@link FunctionFactoryDescriptor#isRowCount()}.
     *
     * @return true when the group by function counts the rows whose arguments are not NULL
     */
    default boolean isNonNullRowCount() {
        return false;
    }

    /**
     * Returns true if the window function ranks a row among its peers, so that a window without ORDER BY, where every
     * row is a peer of every other, gives every row of a partition the same value whatever order the rows come in:
     * rank(), dense_rank(), percent_rank() and cume_dist().
     *
     * @return true if the window function ranks a row among its peers
     */
    default boolean isPeerRanking() {
        return false;
    }

    /**
     * @return true if the {@link Function} produced by the factory is guaranteed to be constant for
     * a query such that its result does not depend on any {@link Record} in the result set, i.e. now().
     */
    default boolean isRuntimeConstant() {
        return false;
    }

    /**
     * Whether {@link #newInstance} builds a {@link io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider} for
     * a call over these bound arguments, known without building it; only the values of constant arguments are read.
     * The answer holds for arguments {@link #newInstance} accepts. The default answers false.
     *
     * @param args                the bound arguments of the call, never modified
     * @param isSymbolTableStatic whether the first argument reads a static symbol table
     * @return true when the built function provides the matched symbol keys
     */
    default boolean isSymbolKeySetProvider(@Transient ObjList<BoundExpression> args, boolean isSymbolTableStatic) {
        return false;
    }

    /**
     * Whether the function the factory builds is the text of its first argument, a SYMBOL, as a cast to STRING is, and
     * a {@link io.questdb.griffin.engine.functions.UnaryFunction} over that argument: a call that reads a SYMBOL as its
     * text, see {@link #getSymbolReadBound}, binds over the argument in its place.
     */
    default boolean isSymbolText() {
        return false;
    }

    /**
     * Returns true if the first argument of the function names a table, view, materialized view or
     * live view, whose metadata the function reads, e.g. table_columns(). In a view, such a function
     * reads the object through the view only when the view's definition names it, which is why
     * CREATE VIEW and ALTER VIEW record a constant argument among the dependencies of the view, see
     * {@link SqlExecutionContext.TableFunctionView#isDependency(io.questdb.cairo.TableToken, io.questdb.cairo.CairoEngine)}.
     *
     * @return true if the first argument of the function names a table
     */
    default boolean isTableNameFunction() {
        return false;
    }

    default boolean isWindow() {
        return false;
    }

    /**
     * The match a call of the function tests between its first argument and its second, see {@link PatternMatch}.
     * The planner reads it from a bound call:
     * <ul>
     *     <li>an index on a SYMBOL column answers a LIKE, a regular expression and its negation;</li>
     *     <li>the prefixes of a GeoHash column answer within();</li>
     *     <li>a regular expression on a join key holds for the key it equals.</li>
     * </ul>
     *
     * @return the match the function tests, or {@link PatternMatch#NONE}
     */
    default PatternMatch getPatternMatch() {
        return PatternMatch.NONE;
    }

    /**
     * Whether the scalar function the factory builds aggregates, element by element, the arrays its variadic
     * arguments pass, as array_elem_sum(arr1, arr2) does. Its signature declares no array type for those arguments,
     * and a GROUP BY expression may call it where the aggregate of the same name would aggregate rows.
     *
     * @return true when the function aggregates its array arguments element by element
     */
    default boolean isArrayElementWiseScalar() {
        return false;
    }

    /**
     * Whether the window function the factory builds aggregates the rows of its frame as the group by function of the
     * same name aggregates the rows of a group, so its value over a frame does not depend on the order of the frame's
     * rows, as sum() and count() over a window do. A window function that reads rows by their position, as
     * row_number(), lag() and first_value() do, or that requires its window to order the rows, declares false.
     *
     * @return true when the window function aggregates its frame regardless of the order of its rows
     */
    default boolean isFrameAggregate() {
        return false;
    }

    /**
     * Whether the group by function the factory builds is a {@link io.questdb.griffin.engine.functions.groupby.GroupingFunction},
     * whose value the grouping set of the row decides rather than the rows of the group, as GROUPING() and
     * GROUPING_ID() are.
     *
     * @return true when the function reports which of its arguments the grouping set of the row rolls up
     */
    default boolean isGroupingSetIndicator() {
        return false;
    }

    /**
     * Whether every function the factory builds returns NULL when any of its arguments is NULL, as arithmetic over
     * numbers does. Decorrelation reads it: such a call over the NULL a LEFT join produces where it finds no row is
     * NULL itself, so the join's NULL stands for its value.
     *
     * @return true when the function returns NULL whenever an argument is NULL
     */
    default boolean isNullPropagating() {
        return false;
    }

    /**
     * Whether the window function takes the value of its argument at the last row of its frame and accumulates
     * nothing, as last_value() does. Respecting nulls, it reads the row its frame ends at, so over a frame that ends
     * at the current row its value is the argument of the row it is handed, whatever row the frame starts at; ignoring
     * nulls, it scans back from that row. {@link FunctionFactoryCache#isFrameEndValue} reads it by name.
     *
     * @return true when the window function's value is its argument at the last row of its frame
     */
    default boolean isFrameEndValue() {
        return false;
    }

    /**
     * Whether the window function reads rows after the current row whatever its frame, as lead() does, so its value
     * for a row waits on the rows that follow it. {@link FunctionFactoryCache#isLookingAhead} reads it by name.
     *
     * @return true when the window function reads rows after the current row
     */
    default boolean isLookingAhead() {
        return false;
    }

    /**
     * Whether the window function counts the rows, or the groups of peer rows, of its partition up to the current row
     * whatever its frame, as row_number(), rank() and dense_rank() do, so its value for a row depends on every row
     * before it in the partition. {@link FunctionFactoryCache#isPrefixCount} reads it by name.
     *
     * @return true when the window function's value is a count over the rows of its partition up to the current row
     */
    default boolean isPrefixCount() {
        return false;
    }

    /**
     * Marks the arguments that the scalar function the factory builds over {@code args} discards and never reads, such
     * as the branch of a {@code CASE} whose WHEN constant no key value matches. The binder, a rewrite of a bound call,
     * see {@link io.questdb.griffin.plan.logical.BoundExpressionRewriter}, and plan paranoia derive the constness of the
     * call and the flags it takes from its arguments from the other arguments alone, as the function holds only those.
     * A factory that ignores every argument declares {@link #isArgumentIgnoring()} instead.
     * <p>
     * The binder asks before {@link #bindCall} validates the arguments, and uses nothing a factory marks for a call its
     * {@code bindCall} rejects. When the factory marks an argument, it first clears {@code discarded}, so that the set
     * holds exactly the discarded arguments; when it marks none, the set holds anything.
     *
     * @param args      the bound arguments of the call, never modified
     * @param discarded the set the factory marks the index of each discarded argument in
     * @return true when the factory marks at least one argument
     */
    default boolean markDiscardedArguments(@Transient ObjList<BoundExpression> args, BitSet discarded) {
        return false;
    }

    /**
     * Creates a new instance of the function. In the process of doing so, it must
     * carefully manage the lifecycle of the functions supplied in the {@code args}
     * list. These are the rules:
     * <ol>
     *   <li>Every function is closed exactly once.
     *   <li>When a function's {@link Function#close()} runs, it transitively closes
     *     all the functions it has retained.
     *   <li>If this method returns {@code null} or throws an exception, the caller closes
     *     all the functions in the {@code args} list.
     *   <li>If this method returns a function, the caller eventually closes that function
     *     and nothing else.
     *   <li>This method may modify the {@code args} list.
     * </ol>
     *
     * @param position            the position in the SQL statement
     * @param args                the list of function arguments
     * @param argPositions        the positions of the arguments in the SQL statement
     * @param configuration       the Cairo configuration
     * @param sqlExecutionContext the SQL execution context
     * @return a new function instance
     * @throws SqlException if the function cannot be created
     */
    Function newInstance(
            int position,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException;

    /**
     * If function has variable number of arguments, this method should return preferred type
     * for a variadic argument at given index.
     * <p>
     * SQL Compiler will use this as a hint to determine type of variadic arguments when they have the
     * UNDEFINED type at compile time.
     *
     * @param sqlPos sql position of the argument being resolved
     * @param argPos index of the argument being resolved
     * @param args   list of arguments, function type can be undefined
     * @return preferred type for variadic arguments
     * @throws SqlException if a function cannot resolve preferred type
     */
    default int resolvePreferredVariadicType(int sqlPos, int argPos, ObjList<Function> args) throws SqlException {
        return ColumnType.STRING;
    }

    default int resolvePreferredVariadicTypeBound(int sqlPos, int argPos, @Transient ObjList<BoundExpression> args) throws SqlException {
        return ColumnType.STRING;
    }

    /**
     * This method should return true when the function signature specifies two parameters
     * of different types, but we want to accept them in the opposite order as well.
     * <p>
     * Example: {@code array + scalar}, where we also want to support {@code scalar + array}.
     * <p>
     * When this returns true, a function signature with the opposite parameter order will
     * be automatically generated.
     *
     * @return true if arguments should be swapped, false otherwise
     */
    default boolean shouldSwapArgs() {
        return false;
    }

    default boolean supportImplicitCastCharToStr() {
        return true;
    }

    /**
     * Checks the type of the first column of the sub-query that a call takes as its argument {@code argIndex}, the
     * column a function reads the sub-query's values from. The binder calls it for each sub-query argument as it binds
     * the call, so that the error points at that column.
     *
     * @param argIndex   the index of the sub-query among the arguments of the call
     * @param columnType the type of the first column of the sub-query
     * @param position   the position of that column in the SQL text
     * @throws SqlException when the function cannot read values of the type
     */
    default void validateCursorColumn(int argIndex, int columnType, int position) throws SqlException {
    }

    default boolean variadicTypeSupportUndefinedBindVariables(int argCount) {
        return true;
    }

    /**
     * What a group by function returns over no input rows.
     */
    enum EmptyInputResult {
        /**
         * NULL, or the value that stands for NULL in a type without one, such as false for BOOLEAN.
         */
        NULL,
        /**
         * Zero, as count() returns.
         */
        ZERO,
        /**
         * Only the function knows.
         */
        UNKNOWN
    }

    /**
     * How the constness of a call follows from the constness of its arguments, see {@link #getConstness}.
     */
    enum Constness {
        /**
         * Constant over constants, runtime constant over constants and runtime constants one at least, and neither
         * over any other argument; constant without arguments.
         */
        ARGUMENTS,
        /**
         * Constant whatever its arguments, as {@code typeOf()} is, and as a function whose arguments do not decide its
         * value, such as {@code version()} or a catalogue function that answers one value, is.
         */
        CONSTANT,
        /**
         * Runtime constant over constants and runtime constants, as {@code now()} is, and as a function whose value is
         * known only once it initializes, such as {@code json_extract()} over a constant document or
         * {@code wait_wal_table()}, is; neither over any other argument.
         */
        RUNTIME_CONSTANT,
        /**
         * Neither, whatever its arguments, as {@code rnd_int()} and {@code systimestamp()} are, as a function that acts
         * on every row it reads, such as {@code cancel_query()}, is, and as one that reads its arguments again on every
         * row, such as {@code regexp_replace()}, is.
         */
        ROW;

        /**
         * The constness, {@link BoundExpression#CONSTANT}, {@link BoundExpression#RUNTIME_CONSTANT} or neither, of a
         * call over arguments that are all constant, {@code isEveryArgumentConstant}, or all constant or runtime
         * constant, {@code isEveryArgumentFixed}.
         */
        public int flagsOf(boolean isEveryArgumentConstant, boolean isEveryArgumentFixed) {
            return switch (this) {
                case ARGUMENTS -> isEveryArgumentConstant ? BoundExpression.CONSTANT
                        : isEveryArgumentFixed ? BoundExpression.RUNTIME_CONSTANT : 0;
                case CONSTANT -> BoundExpression.CONSTANT;
                case RUNTIME_CONSTANT -> isEveryArgumentFixed ? BoundExpression.RUNTIME_CONSTANT : 0;
                case ROW -> 0;
            };
        }
    }

    /**
     * The value a group by function reports over a group of no rows.
     */
    enum EmptyGroupValue {
        /**
         * NULL, or false for a BOOLEAN function.
         */
        NULL,
        /**
         * Zero of the function's LONG or DOUBLE type, as count() reports. Over a group of rows the function reports
         * neither NULL nor a negative value: {@code coalesce(value, 0)} restores the value over no rows where an outer
         * join has no row, and a comparison that every value from zero up passes keeps every group.
         */
        ZERO,
        /**
         * True, as isOrdered() reports. The function is BOOLEAN, which an outer join reads as false where it has no
         * row.
         */
        TRUE
    }

    /**
     * The row of a group whose argument a group by function reports, over rows that ascend by the argument and hold no
     * NULL in it.
     */
    enum EndpointRow {
        /**
         * The function reads more than one row.
         */
        NONE,
        /**
         * The first row, as min(), first() and first_not_null() report.
         */
        FIRST,
        /**
         * The last row, as max(), last() and last_not_null() report.
         */
        LAST
    }

    /**
     * How the value of a group by function depends on the order of its input rows.
     */
    enum OrderDependence {
        /**
         * The value does not depend on the row order; floating-point rounding does not count.
         */
        NONE,
        /**
         * The value depends on the order the input delivers, including which of several tied rows it picks, but
         * without an ORDER BY that order is unspecified: a sort under the aggregate stays, a scan delivers its rows
         * in any order.
         */
        INPUT_ORDER,
        /**
         * The value is defined by the table order of the input, as for first(): a sort under the aggregate stays,
         * and a scan delivers its rows in table order.
         */
        TABLE_ORDER
    }

    /**
     * How the values of a group by function over consecutive parts of a group give its value over the group.
     */
    enum PartialMerge {
        /**
         * The values over the parts do not give the value over the group.
         */
        NONE,
        /**
         * The sum of the values over the parts, as for sum() and count().
         */
        SUM,
        /**
         * The least of the values over the parts, as for min().
         */
        MIN,
        /**
         * The greatest of the values over the parts, as for max().
         */
        MAX,
        /**
         * The sum of the sums of the argument over the parts divided by the sum of its counts, as for avg().
         */
        AVERAGE,
        /**
         * The value over the first part that has a row, as for first(). The function reports its argument at the first
         * row of its input, so the planner may read the value from that row alone, as a SAMPLE BY over the index of its
         * symbol key does.
         */
        FIRST,
        /**
         * The value over the last part that has a row, as for last(). The function reports its argument at the last
         * row of its input, so the planner may read the value from that row alone, as a SAMPLE BY over the index of its
         * symbol key does.
         */
        LAST
    }

    /**
     * The match a call tests between its first argument and its second, see {@link #getPatternMatch}.
     */
    enum PatternMatch {
        /**
         * The call tests no such match.
         */
        NONE,
        /**
         * The text matches a LIKE pattern, as LIKE and ILIKE test.
         */
        LIKE,
        /**
         * The text matches a regular expression, as {@code ~} tests.
         */
        REGEX,
        /**
         * The text does not match a regular expression, as {@code !~} tests: the negation of {@link #REGEX}.
         */
        NOT_REGEX,
        /**
         * The GeoHash lies within one of the prefixes the other arguments spell, as within() tests.
         */
        GEOHASH_PREFIX
    }

    /**
     * How a function reads a SYMBOL first argument, see {@link #getSymbolReadBound}.
     */
    enum SymbolRead {
        /**
         * As any other value of its type; the function declares nothing of its text.
         */
        NONE,
        /**
         * By its keys when its symbol table is static and by its text otherwise, so its value over any SYMBOL is its
         * value over the SYMBOL's text, as for IN and {@code <> ALL}.
         */
        KEY_OR_TEXT,
        /**
         * By its keys, which stand for its values only in a static symbol table: one that is not, as rnd_symbol()'s, may
         * give one value several keys. As for count_distinct() and string_distinct_agg().
         */
        KEY;

        /**
         * Whether the value of the function over a SYMBOL whose symbol table is static, {@code isSymbolTableStatic}, or
         * not, is its value over the SYMBOL's text.
         */
        public boolean isText(boolean isSymbolTableStatic) {
            return this == KEY_OR_TEXT || this == KEY && isSymbolTableStatic;
        }
    }
}
