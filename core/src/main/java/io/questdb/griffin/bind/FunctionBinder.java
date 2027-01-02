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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.functions.constants.StringArrayConstant;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionFlags;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.SubqueryCompiler;
import io.questdb.griffin.SubsampleValidator;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.TypeConstant;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastNullTypeFunctionFactory;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.groupby.DoubleArrayElemAvgGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.DoubleArrayElemMaxGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.DoubleArrayElemMinGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.DoubleArrayElemSumGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.HashJoinGroupByAggregates;
import io.questdb.griffin.engine.functions.window.AbstractWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.FollowingRowsFrame;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateConstructors;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.ConstantValue;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.NullValue;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Binds SQL expressions into pure {@link BoundExpression} trees: walks each expression in post-order,
 * resolves overloads and types through {@link FunctionResolver} and {@link FunctionFactory}'s declarative
 * bind-time contract, folds compile-time constant calls through {@link FunctionInstantiator}, and produces
 * {@link BoundExpression} descriptions without retaining executable {@link Function} instances.
 */
public final class FunctionBinder implements BindCallContext, CallBinder, FunctionResolver.TimestampTextError, PostOrderTreeTraversalAlgo.Visitor, Mutable {
    private static final int BIND_VARIABLE_FLAGS = BoundExpression.RUNTIME_CONSTANT
            | BoundExpression.NON_DETERMINISTIC
            | BoundExpression.STABLE_WITHIN_EXECUTION;
    private static final Log LOG = LogFactory.getLog(FunctionBinder.class);
    private final IntList argumentPositions;
    private final IntList argumentTypes;
    private final ObjList<BoundExpression> arguments = new ObjList<>();
    /**
     * The sub-queries {@link #bindSubquery} bound for the expressions of the queries that bind now, those of the
     * innermost last, and in {@link #boundSubqueryModels} their models, see {@link #reuseSubqueries}.
     */
    private final ObjList<Subquery> boundSubqueries = new ObjList<>();
    private final ObjList<QueryModel> boundSubqueryModels = new ObjList<>();
    private final ObjList<BoundExpression> callArguments = new ObjList<>();
    private final IntList callPositions;
    private final MonotonicTimestampFunctionFactory.ConstantArguments constantArguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
    // stops at a node that reads a column, a bind variable or a sub-query, see readConstantValue() and
    // evaluatePredicate()
    private final ExpressionVisitor constantNodeTest = expression ->
            expression.isConstant() && ReferencedColumns.referencedColumnId(expression) < 0 ? TreeWalk.CONTINUE : TreeWalk.STOP;
    private final ObjList<BoundExpression> conversionArguments = new ObjList<>(2);
    private final IntList conversionPositions = new IntList(2);
    private final BindContext ctx;
    private final Decimal128 decimal128 = new Decimal128();
    private final Decimal256 decimal256 = new Decimal256();
    // the arguments the function of the call being bound discards, see FunctionFactory.markDiscardedArguments()
    private final BitSet discardedArguments = new BitSet(BitSet.BITS_PER_WORD);
    private final ObjList<BoundExpression> expressionStack = new ObjList<>();
    /**
     * The column references of the expressions folds drop, each with the column id in the high int and the text
     * position in the low int: the query references the columns although its plan no longer reads them.
     */
    private final LongList foldedReferences;
    private final ExpressionVisitor foldedReferenceRecorder;
    private final ExpressionVisitor foldedSubqueryCollector;
    // the frame of each root binding now, innermost last, and frames the binder reuses beyond them
    private final ObjList<ExpressionFrame> frames = new ObjList<>();
    private final RetainedCapacity framesRetainedCapacity = new RetainedCapacity(4);
    // positional bind indices first encountered as UNDEFINED during the current compilation
    private final IntHashSet inferredBindIndices = new IntHashSet();
    private final IntList positionStack;
    private final FunctionResolver.Resolution resolution = new FunctionResolver.Resolution();
    private final FunctionResolver resolver;
    private final SubqueryCompiler subqueryCompiler;
    private final TemporalLiteralBinder temporalLiteralBinder;
    private final PostOrderTreeTraversalAlgo traverseAlgo;
    /**
     * The sub-queries that the WHERE clauses of the blocks binding now read as values, which their blocks bound before
     * the clauses, see {@link #addValueSubquery}, innermost last: by model, the sub-query, and the id of the column of
     * the join step that publishes the value of a correlated one, -1 for any other.
     */
    private final IntList valueSubqueryColumnIds;
    private final ObjList<QueryModel> valueSubqueryModels = new ObjList<>();
    private final ObjList<Subquery> valueSubqueries = new ObjList<>();
    private final ArrayColumnTypes windowKeyTypes = new ArrayColumnTypes();
    private BoundExpression foldedSubqueryTarget;
    // the frame of the root binding now, null between bindings
    private ExpressionFrame frame;
    private int frameCount;
    private boolean isCallResolving;
    private boolean isPolicyBinding;
    private int peakFrameCount;
    // the sub-queries bindSubquery() returns next, in order, see reuseSubqueries()
    private int reusableSubqueryHi;
    private int reusableSubqueryLo;

    /**
     * Allocates descriptions from the context's pools.
     */
    FunctionBinder(
            BindContext ctx,
            FunctionResolver resolver,
            SubqueryCompiler subqueryCompiler,
            PostOrderTreeTraversalAlgo traverseAlgo,
            CompilerTemporaries temporaries
    ) {
        this.ctx = ctx;
        this.resolver = resolver;
        this.subqueryCompiler = subqueryCompiler;
        this.traverseAlgo = traverseAlgo;
        this.argumentPositions = temporaries.newIntList();
        this.argumentTypes = temporaries.newIntList();
        this.callPositions = temporaries.newIntList();
        this.foldedReferences = temporaries.newLongList();
        this.foldedReferenceRecorder = expression -> {
            final int columnId = ReferencedColumns.referencedColumnId(expression);
            if (columnId > -1) {
                recordFoldedReference(columnId, expression.getPosition());
            }
            return TreeWalk.CONTINUE;
        };
        this.positionStack = temporaries.newIntList();
        this.valueSubqueryColumnIds = temporaries.newIntList();
        this.foldedSubqueryCollector = expression -> {
            if (expression instanceof CursorExpression cursor) {
                foldedSubqueryTarget.addFoldedSubquery(cursor.getSubquery());
            } else if (expression instanceof ColumnExpression column) {
                final int columnId = column.getColumnId();
                for (int i = valueSubqueryColumnIds.size() - 1; i >= 0; i--) {
                    if (valueSubqueryColumnIds.getQuick(i) == columnId) {
                        foldedSubqueryTarget.addFoldedSubquery(valueSubqueries.getQuick(i));
                        break;
                    }
                }
            }
            foldedSubqueryTarget.copyFoldedSubqueriesFrom(expression);
            return TreeWalk.CONTINUE;
        };
        this.temporalLiteralBinder = new TemporalLiteralBinder(this, ctx, resolver, arguments, temporaries);
    }

    /**
     * A binder over the context of a stand-alone statement binder of the compiler, which must outlive it.
     */
    @TestOnly
    public static FunctionBinder newStandalone(SqlCompilerImpl compiler, FunctionParser parser) {
        return compiler.newStandaloneBinder(parser).ctx.functionBinder;
    }

    /**
     * Input schema and alias are borrowed only for this call.
     */
    public BoundExpression bind(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, input, inputAlias, ColumnType.UNDEFINED, executionContext);
    }

    /**
     * The preferred type applies only to an otherwise untyped root parameter.
     */
    public BoundExpression bind(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            int preferredType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.SCALAR, input, inputAlias, preferredType, null, null, null, executionContext);
    }

    /**
     * Binds a scalar expression above an aggregate using caller-selected subtree
     * replacements. Both lists are borrowed only for this call; matching uses AST
     * identity and never merges separate SQL occurrences.
     */
    public BoundExpression bind(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.SCALAR, input, inputAlias, ColumnType.UNDEFINED, replacementNodes, replacementColumns, null, executionContext);
    }

    /**
     * Binds one reviewed aggregate root; its arguments use ordinary scalar binding.
     */
    public FunctionExpression bindAggregate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert ctx.isAggregate(node);
        return (FunctionExpression) bind(node, BindingRole.AGGREGATE, input, inputAlias, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    @Override
    public BoundExpression bindCall(
            CharSequence name,
            int position,
            ObjList<? extends BoundExpression> args,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindCallRoot(name, position, args, 0, args.size(), input, executionContext);
    }

    @Override
    public BoundExpression bindCall(CharSequence name, int position, int base, OutputSchema input, SqlExecutionContext executionContext)
            throws SqlException {
        try {
            return bindCallRoot(name, position, callArguments, base, callArguments.size(), input, executionContext);
        } finally {
            callArguments.setPos(base);
        }
    }

    @Override
    public BoundExpression bindCall(
            CharSequence name,
            int position,
            BoundExpression left,
            BoundExpression right,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int base = callArguments.size();
        callArguments.add(left);
        callArguments.add(right);
        return bindCall(name, position, base, input, executionContext);
    }

    /**
     * Binds a scalar expression whose root binds as the overload it selects, an aggregate included, see
     * {@link BindingRole#CLASSIFYING_ROOT}. Input schema and alias are borrowed only for this call.
     */
    public BoundExpression bindClassifyingRoot(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.CLASSIFYING_ROOT, input, inputAlias, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    /**
     * Reads {@code value}, STRING, VARCHAR or SYMBOL text, as a comparison with a TIMESTAMP or DATE operand of
     * {@code operandType} reads it under {@code reading}, see {@link TemporalLiteralBinder#bindComparedValue}.
     *
     * @return the value read, or null for constant text an {@link TemporalReading#EXACT} reading finds equal to no value
     * of the operand's type
     * @throws SqlException the error of {@code =} for constant text that spells no instant the operand holds
     */
    public @Nullable BoundExpression bindComparedValue(BoundExpression value, int operandType, TemporalReading reading) throws SqlException {
        return temporalLiteralBinder.bindComparedValue(value, operandType, reading, isPolicyBinding);
    }

    @Override
    public BoundExpression bindEmptyGroupValue(
            FunctionFactory.EmptyGroupValue value,
            int type,
            int position,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ConstantExpression constant = switch (value) {
            case NULL -> ctx.planNodes.constants.next().ofNull(position);
            case ZERO -> ctx.planNodes.constants.next().ofInt(0, position);
            case TRUE -> ctx.planNodes.constants.next().ofBoolean(true, position);
        };
        return constant.getDataType() == type ? constant
                : bindCall("cast", position, constant, ctx.planNodes.types.next().of(type, position), input, executionContext);
    }

    public BoundExpression bindGroupByExpression(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert ctx.isAggregate(node);
        return bind(node, BindingRole.GROUP_BY_EXPRESSION, input, inputAlias, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    public BoundExpression bindGroupByExpression(
            ExpressionNode node,
            OutputSchema input,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindGroupByExpression(node, input, null, replacementNodes, replacementColumns, executionContext);
    }

    public BoundExpression bindGroupByExpression(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert ctx.isAggregate(node);
        return bind(node, BindingRole.GROUP_BY_EXPRESSION, input, inputAlias, ColumnType.UNDEFINED, replacementNodes, replacementColumns, null, executionContext);
    }

    /**
     * Binds a native-table predicate eligible for timestamp intrinsics. The
     * source filter parses direct literals at the designated column's
     * precision; projections and ordinary row filters use adaptive precision.
     */
    public BoundExpression bindPredicate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindPredicate(node, input, inputAlias, null, executionContext);
    }

    /**
     * Timestamp provenance sets are borrowed only for this call.
     */
    public BoundExpression bindPredicate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            IntHashSet nativeTimestampIds,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bindPredicate(node, input, inputAlias, nativeTimestampIds, ColumnType.UNDEFINED, executionContext);
    }

    /**
     * The preferred type applies to an untyped conjunct parameter, before AND binding. An untyped parameter that is the
     * whole predicate is BOOLEAN, the only type a predicate admits.
     */
    public BoundExpression bindPredicate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            IntHashSet nativeTimestampIds,
            int preferredRootType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.PREDICATE, input, inputAlias, node.type == ExpressionNode.BIND_VARIABLE ? ColumnType.BOOLEAN : preferredRootType,
                null, null, nativeTimestampIds, executionContext);
    }

    /**
     * {@link #bindPredicate(ExpressionNode, OutputSchema, CharSequence, SqlExecutionContext)} with the subtree
     * replacements of {@link #bind(ExpressionNode, OutputSchema, CharSequence, ObjList, ObjList, SqlExecutionContext)}.
     */
    public BoundExpression bindPredicate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.PREDICATE, input, inputAlias, node.type == ExpressionNode.BIND_VARIABLE ? ColumnType.BOOLEAN : ColumnType.UNDEFINED,
                replacementNodes, replacementColumns, null, executionContext);
    }

    /**
     * Binds a cursor call that a FROM clause or a SELECT list reads rows from, see {@link BindingRole#TABLE_FUNCTION}:
     * its arguments bind, fold and convert as those of any other call, except a sub-query, which compiles, see
     * {@link #createCompiledCursor}. A call of a SELECT list passes the columns of the input of the SELECT as
     * {@code selectInput}, see {@link #bindStandaloneName}; a call of a FROM clause passes null.
     */
    public BoundExpression bindTableFunction(
            ExpressionNode node,
            @Nullable OutputSchema selectInput,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert node.type == ExpressionNode.FUNCTION;
        return bind(node, BindingRole.TABLE_FUNCTION, selectInput != null ? selectInput : ctx.emptySchema, null,
                ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    /**
     * An UPDATE target type also defines weak-dimension array roots.
     */
    public BoundExpression bindUpdateAssignment(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            int targetType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.UPDATE_ASSIGNMENT, input, inputAlias, targetType, null, null, null, executionContext);
    }

    /**
     * Binds a root that a plan node outputs as a column: a projection, a grouping key or a value
     * computed over aggregates. An untyped root parameter becomes STRING.
     */
    public BoundExpression bindValue(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.SCALAR, input, inputAlias, ColumnType.STRING, null, null, null, executionContext);
    }

    /**
     * {@link #bindValue(ExpressionNode, OutputSchema, CharSequence, SqlExecutionContext)} with the subtree
     * replacements of {@link #bind(ExpressionNode, OutputSchema, CharSequence, ObjList, ObjList, SqlExecutionContext)}.
     */
    public BoundExpression bindValue(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.SCALAR, input, inputAlias, ColumnType.STRING, replacementNodes, replacementColumns, null, executionContext);
    }

    /**
     * Binds under the caller's configured WindowContext, validating the call and capturing its flags
     * without constructing a WindowFunction. The caller clears the context.
     */
    public FunctionExpression bindWindow(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert node.type == ExpressionNode.FUNCTION;
        if (executionContext.getWindowContext().isEmpty()) {
            throw SqlException.emptyWindowContext(node.position);
        }
        return (FunctionExpression) bind(node, BindingRole.WINDOW, input, inputAlias, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    @Override
    public void clear() {
        resetScratch();
        inferredBindIndices.clear();
        temporalLiteralBinder.clear();
        final int retainedFrames = framesRetainedCapacity.endUse(peakFrameCount);
        if (frames.size() > retainedFrames) {
            frames.remove(retainedFrames, frames.size() - 1);
        }
        peakFrameCount = 0;
    }

    /**
     * Resets expression binding scratch state without ending the statement's retention window.
     */
    public void reset() {
        resetScratch();
        temporalLiteralBinder.reset();
    }

    private void resetScratch() {
        assert frameCount == 0 : "a root is binding";
        expressionStack.clear();
        positionStack.clear();
        arguments.clear();
        argumentPositions.clear();
        argumentTypes.clear();
        callArguments.clear();
        callPositions.clear();
        conversionArguments.clear();
        conversionPositions.clear();
        foldedReferences.clear();
        resolution.clear();
        isPolicyBinding = false;
        boundSubqueries.clear();
        boundSubqueryModels.clear();
        reusableSubqueryLo = 0;
        reusableSubqueryHi = 0;
        valueSubqueryColumnIds.clear();
        valueSubqueryModels.clear();
        valueSubqueries.clear();
    }

    @TestOnly
    public void clearExpressions() {
        try {
            ctx.functionInstantiator.clear();
        } finally {
            clear();
            ctx.expressionRewriter.clear();
            ctx.planNodes.clearExpressions();
        }
    }

    @Override
    public ConstantExpression constant(Function function, int position) {
        return constant(function, null, position);
    }

    /**
     * The constant of the value {@code function} reads from {@code record}, null for a constant function.
     */
    public ConstantExpression constant(Function function, @Nullable Record record, int position) {
        return switch (ColumnType.tagOf(function.getType())) {
            case ColumnType.ARRAY_STRING ->
                    ctx.planNodes.constants.next().ofStringArray((StringArrayConstant) function, position);
            case ColumnType.TIMESTAMP ->
                    ctx.planNodes.constants.next().ofTimestamp(function.getTimestamp(record), function.getType(), position);
            case ColumnType.STRING ->
                    ctx.planNodes.constants.next().ofString(Chars.toString(function.getStrA(record)), position);
            case ColumnType.SYMBOL ->
                    ctx.planNodes.constants.next().ofSymbol(Chars.toString(function.getSymbol(record)), position);
            case ColumnType.VARCHAR -> ctx.planNodes.constants.next().ofVarchar(function.getVarcharA(record), position);
            case ColumnType.BYTE -> ctx.planNodes.constants.next().ofByte(function.getByte(record), position);
            case ColumnType.SHORT -> ctx.planNodes.constants.next().ofShort(function.getShort(record), position);
            case ColumnType.DATE -> ctx.planNodes.constants.next().ofDate(function.getDate(record), position);
            case ColumnType.IPv4 -> ctx.planNodes.constants.next().ofIPv4(function.getIPv4(record), position);
            case ColumnType.CHAR -> ctx.planNodes.constants.next().ofChar(function.getChar(record), position);
            case ColumnType.BOOLEAN -> ctx.planNodes.constants.next().ofBoolean(function.getBool(record), position);
            case ColumnType.INT -> ctx.planNodes.constants.next().ofInt(function.getInt(record), position);
            case ColumnType.LONG -> ctx.planNodes.constants.next().ofLong(function.getLong(record), position);
            case ColumnType.LONG256 -> ctx.planNodes.constants.next().ofLong256(function.getLong256A(record), position);
            case ColumnType.UUID ->
                    ctx.planNodes.constants.next().ofUuid(function.getLong128Lo(record), function.getLong128Hi(record), position);
            case ColumnType.LONG128 ->
                    ctx.planNodes.constants.next().ofLong128(function.getLong128Lo(record), function.getLong128Hi(record), position);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    ctx.planNodes.constants.next().ofGeoHash(GeoHashes.getGeoLong(function.getType(), function, record), function.getType(), position);
            case ColumnType.FLOAT -> ctx.planNodes.constants.next().ofFloat(function.getFloat(record), position);
            case ColumnType.DOUBLE -> ctx.planNodes.constants.next().ofDouble(function.getDouble(record), position);
            case ColumnType.NULL -> ctx.planNodes.constants.next().ofNull(position);
            case ColumnType.DECIMAL8 ->
                    ctx.planNodes.constants.next().ofDecimal(function.getType(), 0, 0, 0, function.getDecimal8(record), position);
            case ColumnType.DECIMAL16 ->
                    ctx.planNodes.constants.next().ofDecimal(function.getType(), 0, 0, 0, function.getDecimal16(record), position);
            case ColumnType.DECIMAL32 ->
                    ctx.planNodes.constants.next().ofDecimal(function.getType(), 0, 0, 0, function.getDecimal32(record), position);
            case ColumnType.DECIMAL64 ->
                    ctx.planNodes.constants.next().ofDecimal(function.getType(), 0, 0, 0, function.getDecimal64(record), position);
            case ColumnType.DECIMAL128 -> {
                function.getDecimal128(record, decimal128);
                yield ctx.planNodes.constants.next().ofDecimal(function.getType(), 0, 0, decimal128.getHigh(), decimal128.getLow(), position);
            }
            case ColumnType.DECIMAL256 -> {
                function.getDecimal256(record, decimal256);
                yield ctx.planNodes.constants.next().ofDecimal(function.getType(), decimal256.getHh(), decimal256.getHl(),
                        decimal256.getLh(), decimal256.getLl(), position);
            }
            case ColumnType.INTERVAL -> {
                final Interval interval = function.getInterval(record);
                yield ctx.planNodes.constants.next().ofInterval(interval.getLo(), interval.getHi(), function.getType(), position);
            }
            case ColumnType.BINARY -> {
                if (function.getBin(record) != null) {
                    throw new IllegalStateException("non-null BINARY constant");
                }
                yield ctx.planNodes.constants.next().ofBinaryNull(position);
            }
            default -> throw new IllegalStateException("unexpected constant type");
        };
    }

    @Override
    public boolean descend(ExpressionNode node) throws SqlException {
        final int replacementIndex = frame.replacementIndex(node);
        if (replacementIndex > -1) {
            pushExpression(pushReplacement(frame.replacementColumns.getQuick(replacementIndex), node.position), node.position);
            return false;
        }
        validateNode(node);
        return true;
    }

    @Override
    public int evaluatePredicate(BoundExpression predicate, SqlExecutionContext executionContext) {
        if (!predicate.walk(constantNodeTest)) {
            return NullValue.UNKNOWN;
        }
        try (Function function = ctx.functionInstantiator.instantiate(predicate, ctx.emptySchema, executionContext)) {
            return function.getBool(null) ? NullValue.TRUE : NullValue.FALSE;
        } catch (SqlException | ImplicitCastException e) {
            return NullValue.MAY_FAIL;
        } catch (CairoException e) {
            if (e.isCritical() || isPassthroughFactoryError(e)) {
                throw e;
            }
            return NullValue.MAY_FAIL;
        }
    }

    @Override
    public @Nullable BoundExpression foldConstantCall(FunctionExpression call, SqlExecutionContext executionContext) {
        final FunctionFactoryDescriptor overload = call.getOverload();
        final ObjList<BoundExpression> args = call.getArguments();
        if (!call.walk(constantNodeTest)) {
            final FunctionFactory factory = overload.getFactory();
            final boolean isArgumentIgnoring = factory.isArgumentIgnoring();
            final boolean hasDiscarded = !isArgumentIgnoring && args.size() > 0 && factory.markDiscardedArguments(args, discardedArguments);
            if (!isArgumentIgnoring && !hasDiscarded) {
                return call;
            }
            for (int i = 0, n = args.size(); i < n; i++) {
                final BoundExpression arg = args.getQuick(i);
                final boolean isDiscarded = isArgumentIgnoring || discardedArguments.get(i);
                if (!isDiscarded) {
                    if (!arg.walk(constantNodeTest)) {
                        return call;
                    }
                } else if (!arg.walk(constantNodeTest) && ColumnType.tagOf(arg.getDataType()) == ColumnType.RECORD) {
                    return call;
                }
            }
        }
        final int position = call.getPosition();
        try (Function folded = ctx.functionInstantiator.evaluateConstantCallAsInstantiated(
                overload, position, overload.getName(), args, call.getArgumentPositions(), ctx.emptySchema, executionContext
        )) {
            if (folded instanceof ConstantFunction && canMaterializeConstant(folded)) {
                return constant(folded, position).withAdministrativeFact(RequirementFact.firstAdministrative(call));
            }
            final int flags = FunctionFlags.of(folded);
            return flags == call.getFunctionFlags() ? call : ctx.planNodes.functions.next().ofWithFlags(call, flags);
        } catch (SqlException | ImplicitCastException e) {
            return null;
        } catch (CairoException e) {
            if (e.isCritical() || isPassthroughFactoryError(e)) {
                throw e;
            }
            return null;
        }
    }

    @Override
    public ObjList<BoundExpression> getCallArguments() {
        return callArguments;
    }

    @Override
    public SqlExecutionContext getExecutionContext() {
        return frame.executionContext;
    }

    @TestOnly
    public BoundExpressionRewriter getExpressionRewriter() {
        return ctx.expressionRewriter;
    }

    @TestOnly
    public int getFrameCount() {
        return frames.size();
    }

    @TestOnly
    public FunctionInstantiator getFunctionInstantiator() {
        return ctx.functionInstantiator;
    }

    @Override
    public IntList getScratchArgTypes() {
        return argumentTypes;
    }

    @Override
    public boolean hasEqualityOverload(int leftType, int rightType) {
        return resolver.hasEqualityOverload(leftType, rightType);
    }

    @Override
    public boolean hasIntrinsicIntegerCall(CharSequence name, BoundExpression left, BoundExpression right) {
        return resolver.hasIntrinsicIntegerCall(name, left, right);
    }

    boolean hasIntrinsicColumnEquality(int leftType, int rightType) {
        return resolver.hasIntrinsicColumnEquality(leftType, rightType);
    }

    boolean isIntrinsicConjunction(ExpressionNode node) {
        if (node.isImplicitConjunction) {
            return true;
        }
        if (!node.isAnd()) {
            return false;
        }
        final ObjList<FunctionFactoryDescriptor> overloads = resolver.getFunctionFactoryCache().getOverloadList(node.token);
        return overloads != null && overloads.size() == 1 && overloads.getQuick(0).isAnd();
    }

    public boolean isGroupBy(CharSequence name) {
        return resolver.getFunctionFactoryCache().isGroupBy(name);
    }

    @Override
    public boolean isSymbolTableStatic(BoundExpression expression) {
        if (expression instanceof ColumnExpression column) {
            final OutputSchema input = frame.input;
            if (input == null) {
                return false;
            }
            final int index = input.getColumnIndexById(column.getColumnId());
            return index >= 0 && input.isSymbolTableStatic(index);
        }
        if (expression instanceof OuterColumnExpression outer) {
            return outer.isSymbolTableStatic();
        }
        return expression instanceof FunctionExpression call && call.isSymbolTableStatic();
    }

    @Override
    public ConstantExpression nextConstant() {
        return ctx.planNodes.constants.next();
    }

    @Override
    public boolean isBoundCallPreserved(FunctionExpression call, OutputSchema input, SqlExecutionContext executionContext) {
        final FunctionFactory factory = call.getOverload().getFactory();
        final ObjList<BoundExpression> args = call.getArguments();
        final IntList argPositions = call.getArgumentPositions();
        final int position = call.getPosition();
        final CairoConfiguration config = resolver.getConfiguration();
        enterFrame(null, input, null, executionContext);
        try {
            final BoundExpression simplified = factory.bindCall(position, args, argPositions, config, this);
            if (simplified != null) {
                final int ignored = BoundExpression.DESIGNATED_TIMESTAMP
                        | BoundExpression.ORDERED_INPUT
                        | BoundExpression.STATIC_SYMBOL_TABLE;
                final int expectedFlags = call.getFunctionFlags() & ~ignored;
                final int actualFlags = simplified.getFunctionFlags() & ~ignored;
                return simplified.getDataType() == call.getDataType()
                        && (actualFlags & (expectedFlags | ~BoundExpression.STABLE_WITHIN_EXECUTION)) == expectedFlags;
            }
            return factory.resolveResultType(position, args, argPositions, config, this) == call.getDataType();
        } catch (SqlException | ImplicitCastException | CairoException e) {
            return false;
        } finally {
            exitFrame();
        }
    }

    @Override
    public boolean readConstantValue(BoundExpression expression, ConstantValue sink) throws SqlException {
        if (!expression.walk(constantNodeTest)) {
            return false;
        }
        try (Function function = ctx.functionInstantiator.instantiate(expression, frame.input, frame.executionContext)) {
            if (ColumnType.isArray(function.getType())) {
                return sink.ofArray(function.getArray(null), ArrayConstant.isUntypedEmpty(function));
            }
            return ColumnType.tagOf(function.getType()) == ColumnType.BINARY && sink.ofBinary(function.getBin(null));
        } catch (CairoException e) {
            if (isPassthroughFactoryError(e)) {
                throw e;
            }
            // the error that building the function reports, which the binder reports as is, not as the factory's
            throw SqlException.$(e.getPosition(), e.getFlyweightMessage());
        }
    }

    @Override
    public FunctionExpression rebindWindow(FunctionExpression call, WindowSpec spec, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final FunctionFactory factory = call.getOverload().getFactory();
        final boolean hasArguments = call.getArgumentCount() > 0;
        enterFrame(null, input, null, executionContext);
        try {
            WindowBinder.configureWindowContext(executionContext, spec, input, windowKeyTypes);
            final WindowContext windowContext = executionContext.getWindowContext();
            final int windowFlags = bindWindowCall(factory, call.getPosition(), hasArguments ? call.getArguments() : null,
                    hasArguments ? call.getArgumentPositions() : null, windowContext, resolver.getConfiguration());
            final int flags = computeWindowFlags(factory, windowFlags, windowContext, call.getArguments());
            return flags == call.getFunctionFlags() ? call : ctx.planNodes.functions.next().ofWithFlags(call, flags);
        } finally {
            executionContext.clearWindowContext();
            exitFrame();
        }
    }

    /**
     * The error of a comparison of a TIMESTAMP with constant text that does not parse as a timestamp. Interval
     * extraction over a designated timestamp once raised these messages, so a comparison reports them wherever it
     * binds: {@code =}, {@code !=} and {@code <>} report
     * {@code invalid timestamp} for a literal, otherwise {@code Invalid date [str=text]}, and for text with
     * {@code ;} {@code not a timestamp, use IN keyword with intervals} for a literal, otherwise
     * {@code Not a date, use IN keyword with intervals}; a range comparison reports {@code Invalid date [str=text]}
     * with a literal quoted; a BETWEEN bound reports a bare {@code Invalid date} for a literal. A comparison of a
     * DATE, which interval extraction never implements, and any other call report {@code Invalid date [str=text]}.
     */
    @Override
    public SqlException timestampTextError(CharSequence operator, int index, CharSequence text, int position) {
        return temporalLiteralBinder.timestampTextError(operator, index, text, position);
    }

    @Override
    public void visit(ExpressionNode node) throws SqlException {
        final int count = node.paramCount;
        final BoundExpression expression;
        if (count == 0) {
            expression = switch (node.type) {
                case ExpressionNode.LITERAL -> {
                    if (isStandaloneRole()) {
                        yield bindStandaloneName(node);
                    }
                    final int index = findColumn(node, frame.input, frame.inputAlias);
                    if (index == -1
                            && (ctx.expandedViews.size() > 0 || frame.executionContext.allowBareNoArgFunctionCalls())
                            && isNoArgCall(node)) {
                        ctx.recordBareNoArgCall(node);
                        yield resolveCall(node, 0);
                    }
                    yield createColumn(node, index);
                }
                case ExpressionNode.BIND_VARIABLE -> createParameter(node);
                case ExpressionNode.MEMBER_ACCESS -> {
                    final String value = Chars.startsWith(node.token, '\'')
                            ? Chars.toString(node.token, 1, node.token.length() - 1, node.token.charAt(0))
                            : Chars.toString(node.token);
                    yield ctx.planNodes.constants.next().ofString(value, node.position).markLiteral(null);
                }
                case ExpressionNode.CONSTANT -> createConstant(node.position, node.token, frame.executionContext);
                case ExpressionNode.QUERY -> createQuery(node, frame.executionContext);
                default -> resolveCall(node, 0);
            };
        } else {
            expression = resolveCall(node, count);
        }
        pushExpression(expression, node.position);
        if (node.type == ExpressionNode.LITERAL) {
            ProjectedOffsetRewriter.bindProjectedOffsets(node, this, frame);
        }
    }

    private static int computeCursorFlags(FunctionFactory factory, ObjList<BoundExpression> arguments) {
        boolean isStable = factory.isStableWithinExecution();
        for (int i = 0, n = arguments.size(); i < n; i++) {
            isStable &= (arguments.getQuick(i).getFunctionFlags() & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
        }
        return (factory.isRuntimeConstant() ? BoundExpression.RUNTIME_CONSTANT : 0)
                | (factory.isNonDeterministic() ? BoundExpression.NON_DETERMINISTIC : 0)
                | (factory.isRandom() ? BoundExpression.RANDOM : 0)
                | (isStable ? BoundExpression.STABLE_WITHIN_EXECUTION : 0)
                | (factory.supportsRandomAccess() ? 0 : BoundExpression.NO_RANDOM_ACCESS)
                | (factory.supportsParallelism() ? 0 : BoundExpression.NO_PARALLELISM | BoundExpression.SERIAL);
    }

    /**
     * The constness of a scalar call, which follows from the arguments its function reads as its factory declares:
     * the arguments in {@code discarded}, when not null, decide nothing.
     */
    private static int computeScalarConstness(FunctionFactory factory, ObjList<BoundExpression> arguments, @Nullable BitSet discarded) {
        boolean isAllConstant = true;
        boolean isAllFixed = true;
        for (int i = 0, n = arguments.size(); i < n; i++) {
            if (discarded != null && discarded.get(i)) {
                continue;
            }
            final int argFlags = arguments.getQuick(i).getFunctionFlags();
            isAllConstant &= (argFlags & BoundExpression.CONSTANT) != 0;
            isAllFixed &= (argFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
        }
        return factory.getConstness(arguments).flagsOf(isAllConstant, isAllFixed);
    }

    /**
     * The flags of a scalar call: those its factory declares, the constness, and the flags of the arguments its function
     * reads, none when the factory ignores its arguments and none of the arguments in {@code discarded}, when not null.
     */
    private static int computeScalarFlags(
            FunctionFactoryDescriptor overload,
            int resultType,
            int constnessFlags,
            ObjList<BoundExpression> arguments,
            @Nullable BitSet discarded
    ) {
        final FunctionFactory factory = overload.getFactory();
        boolean isNonDeterministic = factory.isNonDeterministic();
        boolean isRandom = factory.isRandom();
        boolean isStable = factory.isStableWithinExecution();
        boolean supportsRandomAccess = factory.supportsRandomAccess();
        boolean supportsParallelism = factory.supportsParallelism() && !ColumnType.isSymbol(resultType);
        int serialFlag = factory.supportsParallelism() ? 0 : BoundExpression.SERIAL;
        if (!factory.isArgumentIgnoring()) {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                if (discarded != null && discarded.get(i)) {
                    continue;
                }
                final int argFlags = arguments.getQuick(i).getFunctionFlags();
                isNonDeterministic |= (argFlags & BoundExpression.NON_DETERMINISTIC) != 0;
                isRandom |= (argFlags & BoundExpression.RANDOM) != 0;
                isStable &= (argFlags & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
                supportsRandomAccess &= (argFlags & BoundExpression.NO_RANDOM_ACCESS) == 0;
                supportsParallelism &= (argFlags & BoundExpression.NO_PARALLELISM) == 0;
                serialFlag |= argFlags & BoundExpression.SERIAL;
            }
        }
        return constnessFlags
                | (isNonDeterministic ? BoundExpression.NON_DETERMINISTIC : 0)
                | (isRandom ? BoundExpression.RANDOM : 0)
                | (isStable ? BoundExpression.STABLE_WITHIN_EXECUTION : 0)
                | (supportsRandomAccess ? 0 : BoundExpression.NO_RANDOM_ACCESS)
                | (supportsParallelism ? 0 : BoundExpression.NO_PARALLELISM)
                | serialFlag;
    }

    private static boolean isArrayElemAggregateFactory(FunctionFactory factory) {
        return factory instanceof DoubleArrayElemAvgGroupByFunctionFactory
                || factory instanceof DoubleArrayElemMaxGroupByFunctionFactory
                || factory instanceof DoubleArrayElemMinGroupByFunctionFactory
                || factory instanceof DoubleArrayElemSumGroupByFunctionFactory;
    }

    private static boolean isFloatingOrDecimal(int type) {
        return type == ColumnType.DOUBLE || type == ColumnType.FLOAT || ColumnType.isDecimal(type);
    }

    /**
     * The flags of a window call: those its factory declares, the flags of its window, and stability within an
     * execution while every argument has it and the flags of its window do not declare the call non-deterministic. The
     * call takes no other flag from its arguments, as the window function built reports none: the function stores its
     * value for each row of its window, so every read of the call returns that value whatever an argument is, a random
     * or non-deterministic one included, and the window factory alone reads the arguments. Each argument records its
     * own requirements where it binds, and a planner choice that must not merge or repeat a volatile call reads the
     * argument tree, see {@link io.questdb.griffin.plan.logical.LogicalPlans#isVolatile}.
     */
    private static int computeWindowFlags(FunctionFactory factory, int winFlags, WindowContext windowContext, ObjList<BoundExpression> arguments) {
        boolean isStable = factory.isStableWithinExecution() && (winFlags & BoundExpression.NON_DETERMINISTIC) == 0;
        for (int i = 0, n = arguments.size(); i < n; i++) {
            isStable &= (arguments.getQuick(i).getFunctionFlags() & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
        }
        return winFlags
                | windowContextFlags(windowContext)
                | (factory.isNonDeterministic() ? BoundExpression.NON_DETERMINISTIC : 0)
                | (factory.isRandom() ? BoundExpression.RANDOM : 0)
                | (isStable ? BoundExpression.STABLE_WITHIN_EXECUTION : 0)
                | (factory.supportsRandomAccess() ? 0 : BoundExpression.NO_RANDOM_ACCESS)
                | (factory.supportsParallelism() && (winFlags & BoundExpression.NO_PARALLELISM) == 0 ? 0 : BoundExpression.NO_PARALLELISM | BoundExpression.SERIAL);
    }

    private static int findQualifiedColumn(CharSequence name, int dot, OutputSchema input, CharSequence inputAlias) {
        if (input.hasColumnQualifiers()) {
            final int quote = QualifiedNames.isQuotedSlice(name, 0, dot) ? 1 : 0;
            return getColumnIndexQuiet(input, name, quote, dot - quote, name, dot + 1, name.length());
        }
        return QualifiedNames.qualifierEqualsIgnoreCase(name, dot, inputAlias)
                ? getColumnIndexQuiet(input, null, 0, 0, name, dot + 1, name.length()) : -1;
    }

    private static int getColumnIndexQuiet(OutputSchema input, CharSequence qualifier, int qualifierLo, int qualifierHi,
                                           CharSequence name, int lo, int hi) {
        final int index = input.getColumnIndexQuiet(qualifier, qualifierLo, qualifierHi, name, lo, hi);
        return index != -1 || !SqlUtil.isQuoteProtectedAlias(name, lo, hi)
                ? index : input.getColumnIndexQuiet(qualifier, qualifierLo, qualifierHi, name, lo + 1, hi - 1);
    }

    private static boolean hasOnlyColumnArguments(ExpressionNode node) {
        if (node.lhs != null && node.lhs.type != ExpressionNode.LITERAL
                || node.rhs != null && node.rhs.type != ExpressionNode.LITERAL) {
            return false;
        }
        for (int i = 0, n = node.args.size(); i < n; i++) {
            if (node.args.getQuick(i).type != ExpressionNode.LITERAL) {
                return false;
            }
        }
        return true;
    }

    private static boolean canMaterializeConstant(Function function) {
        final int tag = ColumnType.tagOf(function.getType());
        if (!isFoldableConstantType(tag)) {
            return false;
        }
        return tag != ColumnType.BINARY || function.getBin(null) == null;
    }

    private static boolean isFoldableConstantType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.ARRAY, ColumnType.ARRAY_STRING, ColumnType.CURSOR, ColumnType.RECORD,
                 ColumnType.UNDEFINED, ColumnType.PARAMETER, ColumnType.VAR_ARG -> false;
            default -> true;
        };
    }

    private static boolean isLiteral(BoundExpression expression) {
        if (expression instanceof FunctionExpression call) {
            return isNegatedLiteral(call.getIntrinsicName(), call.getArguments());
        }
        return expression instanceof ConstantExpression constant && constant.isLiteral();
    }

    private static boolean isNegatedLiteral(CharSequence name, ObjList<BoundExpression> arguments) {
        return arguments.size() == 1 && Chars.equals(name, "-") && isLiteral(arguments.getQuick(0));
    }

    private static boolean isPassthroughFactoryError(CairoException ce) {
        return ce.isAuthorizationError() || ce.isOutOfMemory() || ce.isInterruption() || ce.isCancellation();
    }

    private static boolean isSymbolCursorLhsType(int type) {
        return type == ColumnType.NULL
                || type == ColumnType.UNDEFINED
                || type == ColumnType.STRING
                || ColumnType.isVarchar(type);
    }

    private static boolean isSymbolCursorRhsType(int type) {
        return ColumnType.isSymbol(type)
                || type == ColumnType.NULL
                || type == ColumnType.STRING
                || ColumnType.isVarchar(type);
    }

    private static boolean isTimestampConvertible(OutputSchema output, int timestampType) {
        if (output.getColumnCount() != 1) {
            return false;
        }
        final int columnType = output.getColumnType(0);
        return ColumnType.isNull(columnType) || ColumnType.isConvertibleFrom(columnType, timestampType);
    }

    private static CharSequence sampleByFunctionClassName(FunctionFactory factory) {
        final String name = factory.getClass().getName();
        return name.endsWith("Factory") ? name.substring(0, name.length() - "Factory".length()) : name;
    }

    private static int windowContextFlags(WindowContext context) {
        return (context.isDesignatedTimestampRead() ? BoundExpression.DESIGNATED_TIMESTAMP : 0)
                | (context.isTimestampOrderRead() ? BoundExpression.ORDERED_INPUT : 0);
    }

    private void beginArguments(int count) {
        arguments.clear();
        callPositions.clear();
        for (int i = 0; i < count; i++) {
            final int index = expressionStack.size() - 1;
            arguments.add(expressionStack.getQuick(index));
            callPositions.add(positionStack.getQuick(index));
            expressionStack.remove(index);
            positionStack.setPos(index);
        }
    }

    /**
     * Binds the expression tree of the node in its role, in a frame of its own: the role, the replacement lists and
     * the native timestamp ids hold for this binding only.
     */
    private BoundExpression bind(
            ExpressionNode node,
            BindingRole role,
            OutputSchema input,
            CharSequence inputAlias,
            int preferredType,
            ObjList<ExpressionNode> replacementNodes,
            ObjList<? extends BoundExpression> replacementColumns,
            IntHashSet nativeTimestampIds,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert replacementNodes == null || replacementNodes.size() == replacementColumns.size();
        enterFrame(role, input, inputAlias, executionContext);
        frame.setReplacements(replacementNodes, replacementColumns);
        frame.nativeTimestampIds = nativeTimestampIds;
        try {
            return bindRoot(node, null, 0, null, 0, 0, preferredType);
        } finally {
            exitFrame();
        }
    }

    /**
     * Pushes the bound arguments {@code args} holds from {@code lo} up to {@code hi} as the operands of the named call,
     * last argument first as a post-order walk visits them, then resolves the call over them.
     */
    private void bindCallArguments(CharSequence name, int position, ObjList<? extends BoundExpression> args, int lo, int hi) throws SqlException {
        for (int i = hi - 1; i >= lo; i--) {
            final BoundExpression arg = args.getQuick(i);
            pushExpression(pushReplacement(arg, arg.getPosition()), arg.getPosition());
        }
        pushExpression(resolveCall(name, position, isGroupBy(name) ? CallRole.AGGREGATE_ROOT : CallRole.ROOT, false, hi - lo), position);
    }

    /**
     * Binds the named call over the already-bound arguments {@code args} holds from {@code lo} up to {@code hi}, in a
     * frame of its own, which has no role.
     */
    private BoundExpression bindCallRoot(
            CharSequence name,
            int position,
            ObjList<? extends BoundExpression> args,
            int lo,
            int hi,
            OutputSchema input,
            SqlExecutionContext executionContext
    ) throws SqlException {
        enterFrame(null, input, null, executionContext);
        try {
            return bindRoot(null, name, position, args, lo, hi, ColumnType.UNDEFINED);
        } finally {
            exitFrame();
        }
    }

    /**
     * Binds the root of the current frame, the expression tree of the node or, without a node, the named call over the
     * already-bound arguments {@code args} holds from {@code lo} up to {@code hi}.
     */
    private BoundExpression bindRoot(
            ExpressionNode node,
            CharSequence callName,
            int callPosition,
            ObjList<? extends BoundExpression> args,
            int lo,
            int hi,
            int preferredType
    ) throws SqlException {
        final SqlExecutionContext executionContext = frame.executionContext;
        final int expressionMark = expressionStack.size();
        final int syntheticNodeMark = ctx.syntheticNodes.getPos();
        final boolean isUpdateAssignment = frame.role == BindingRole.UPDATE_ASSIGNMENT;
        try {
            if (node == null) {
                bindCallArguments(callName, callPosition, args, lo, hi);
            } else {
                bindTree(node, executionContext);
            }
            assert expressionStack.size() == expressionMark + 1;
            BoundExpression root = expressionStack.getQuick(expressionMark);
            if (preferredType != ColumnType.UNDEFINED
                    && (isUpdateAssignment ? ColumnType.isUndefined(root.getDataType()) : root.getDataType() == ColumnType.UNDEFINED)) {
                root = FunctionResolver.assignBoundType(root, preferredType, ctx.planNodes, executionContext);
            }
            return root;
        } finally {
            expressionStack.setPos(expressionMark);
            positionStack.setPos(expressionMark);
            ctx.syntheticNodes.rewind(syntheticNodeMark);
            arguments.clear();
            argumentPositions.clear();
            callPositions.clear();
        }
    }

    private @Nullable BoundExpression bindScalarOrAggregateCall(
            FunctionFactory factory,
            int position,
            @Nullable ObjList<BoundExpression> args,
            @Nullable IntList argPositions,
            CairoConfiguration config
    ) throws SqlException {
        try {
            return factory.bindCall(position, args, argPositions, config, this);
        } catch (SqlException | ImplicitCastException e) {
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && isPassthroughFactoryError(ce)) {
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            throw SqlException.factoryFailure(position, e);
        }
    }

    /**
     * Binds a name in an expression that binds on its own, see {@link BindingRole#STANDALONE}: a column of an enclosing
     * LATERAL scope is no constant, and any other name is an unknown column. A cursor call of a SELECT list resolves a
     * name over the input of the SELECT first, as the rest of the list does. The planner joins the call to that input
     * as a source of its own, once and not per row, so no argument of the call can read a row: only an immediate
     * enclosing call whose overloads all ignore their arguments, see {@link FunctionFactory#isArgumentIgnoring()},
     * accepts a column of the input as a typed NULL constant, recording the folded column reference for authorization
     * and view tracking; any other call needs a constant there, as it does for a column of an enclosing LATERAL scope.
     */
    private BoundExpression bindStandaloneName(ExpressionNode node) throws SqlException {
        final OutputSchema input = frame.input;
        final boolean hasSelectInput = frame.role == BindingRole.TABLE_FUNCTION && input != ctx.emptySchema;
        final int index = hasSelectInput ? findColumn(node, input, null) : -1;
        if (index == -1 && isOuterScopeColumn(node)) {
            throw SqlException.$(node.position, "constant expected");
        }
        if (!hasSelectInput) {
            throw SqlException.invalidColumn(node.position, node.token);
        }
        final int columnIndex = checkColumn(node, index, input, null);
        final ExpressionNode parent = traverseAlgo.peek();
        if (parent == null || parent.type != ExpressionNode.FUNCTION || !isArgumentIgnoring(parent.token)) {
            throw SqlException.$(node.position, "constant expected");
        }
        recordFoldedReference(input.getColumnId(columnIndex), node.position);
        return captureTypedNull(input.getColumnType(columnIndex), node.position);
    }

    /**
     * Walks the expression tree of the root in post-order, after the rewrites its role applies.
     */
    private void bindTree(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final boolean isRewritable = isAstRewritable() && (frame.role != BindingRole.WINDOW || !hasOnlyColumnArguments(node));
        if (isRewritable) {
            // DECLARE references may share parser nodes across occurrences.
            // Reassociation belongs to this binding, never to that shared AST.
            node = ExpressionNode.deepClone(ctx.syntheticNodes, node);
        }
        frame.root = node;
        if (frame.role == BindingRole.PREDICATE) {
            if (isRewritable) {
                ProjectedOffsetRewriter.rewriteAndOffsets(node, frame);
            }
            ProjectedOffsetRewriter.bindTimestampBetweenLowerBound(node, this, frame, executionContext);
        }
        if (isRewritable) {
            // Caller-selected group keys refer to exact subtrees. Reassociating
            // their ancestors here could move children across that boundary.
            node.reassociateConstants(resolver.getConfiguration().getCairoSqlLegacyOperatorPrecedence(), resolver.getFunctionFactoryCache());
        }
        traverseAlgo.traverse(node, this);
    }

    private int bindWindowCall(
            FunctionFactory factory,
            int position,
            @Nullable ObjList<BoundExpression> args,
            @Nullable IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration config
    ) throws SqlException {
        final boolean isBatchExtended = factory instanceof AbstractWindowFunctionFactory.RowsFrames
                && windowContext.isBatchExtendedFrame();
        final boolean isFollowingRows = !isBatchExtended
                && factory instanceof AbstractWindowFunctionFactory.RowsFrames
                && FollowingRowsFrame.isFollowingRows(windowContext);
        if (isBatchExtended) {
            windowContext.enterBatchExtendedFrame();
        } else if (isFollowingRows) {
            windowContext.shiftFrame(FollowingRowsFrame.shiftedRowsLo(windowContext));
        }
        try {
            final int flags = factory.bindWindow(position, args, argPositions, windowContext, config, this);
            if (isBatchExtended) {
                return (flags | BoundExpression.MULTI_PASS)
                        & ~(BoundExpression.ROW_SELECTING | BoundExpression.DESIGNATED_TIMESTAMP);
            }
            return isFollowingRows ? (flags | BoundExpression.MULTI_PASS) & ~BoundExpression.ROW_SELECTING : flags;
        } catch (SqlException | ImplicitCastException e) {
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && isPassthroughFactoryError(ce)) {
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            throw SqlException.factoryFailure(position, e);
        } finally {
            if (isBatchExtended || isFollowingRows) {
                windowContext.restoreFrame();
            }
        }
    }

    private CallRole callRole(ExpressionNode node) {
        if (node == frame.root) {
            return switch (frame.role) {
                case WINDOW -> CallRole.WINDOW_ROOT;
                case AGGREGATE, GROUP_BY_EXPRESSION -> CallRole.AGGREGATE_ROOT;
                case STANDALONE, TABLE_FUNCTION ->
                        node.type == ExpressionNode.FUNCTION && isGroupBy(node.token) ? CallRole.AGGREGATE_ROOT : CallRole.ROOT;
                case CLASSIFYING_ROOT -> ctx.isAggregate(node) ? CallRole.AGGREGATE_ROOT : CallRole.ROOT;
                default -> CallRole.ROOT;
            };
        }
        return isWindowArgument(node) ? CallRole.WINDOW_ARGUMENT : CallRole.ARGUMENT;
    }

    private void captureImplicitConversionsBound(@Nullable IntList positions) throws SqlException {
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final FunctionFactoryDescriptor conversion = resolution.getConversion(i);
            if (conversion != null) {
                final int pos = positions != null ? positions.getQuick(i) : arguments.getQuick(i).getPosition();
                captureImplicitConversionBound(i, pos, conversion, resolution.getConversionType(i));
            }
        }
    }

    private BoundExpression captureTypedNull(int columnType, int position) {
        if (ColumnType.isArray(columnType)) {
            final FunctionFactoryDescriptor castNull = resolver.getFunctionFactoryCache()
                    .getCastOverload(CastNullTypeFunctionFactory.class);
            if (ColumnType.decodeArrayElementType(columnType) == ColumnType.DOUBLE && castNull != null) {
                return ctx.planNodes.functions.next().ofConversion(
                        castNull,
                        ctx.planNodes.constants.next().ofNull(position),
                        ctx.planNodes.types.next().of(columnType, position),
                        position
                );
            }
            return ctx.planNodes.constants.next().ofNull(position);
        }
        return ctx.planNodes.constants.next().ofNullOfType(columnType, position);
    }

    private int computeGroupByFlags(FunctionFactoryDescriptor overload, FunctionFactory factory, int resultType, ObjList<BoundExpression> arguments) {
        final String signature = factory.getSignature();
        int flags = factory.getGroupByFlags(arguments, this)
                | (HashJoinGroupByAggregates.isFusible(factory, arguments) ? BoundExpression.HASH_JOIN_FUSIBLE : 0)
                | (overload.isIntrinsic() && VectorAggregateConstructors.of(signature, 0, signature.indexOf('('), arguments) != null ? BoundExpression.VECTOR_AGGREGATE : 0);
        boolean isAllConstant = true;
        boolean isAllFixed = true;
        boolean isNonDeterministic = factory.isNonDeterministic();
        boolean isRandom = factory.isRandom();
        boolean isStable = factory.isStableWithinExecution();
        boolean supportsRandomAccess = factory.supportsRandomAccess();
        final boolean ignoresArgParallelism = factory.ignoresArgParallelism();
        // the predicate of a FILTER, which runs whatever the aggregate does with its own arguments
        final int predicateIndex = factory instanceof FilteredAggregateFactory ? arguments.size() - 1 : -1;
        boolean hasArgNoParallelism = false;
        if ((flags & BoundExpression.NO_PARALLELISM) != 0) {
            flags |= BoundExpression.SERIAL;
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final int argFlags = arguments.getQuick(i).getFunctionFlags();
            isAllConstant &= (argFlags & BoundExpression.CONSTANT) != 0;
            isAllFixed &= (argFlags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
            isNonDeterministic |= (argFlags & BoundExpression.NON_DETERMINISTIC) != 0;
            isRandom |= (argFlags & BoundExpression.RANDOM) != 0;
            isStable &= (argFlags & BoundExpression.STABLE_WITHIN_EXECUTION) != 0;
            supportsRandomAccess &= (argFlags & BoundExpression.NO_RANDOM_ACCESS) == 0;
            if (!ignoresArgParallelism || i == predicateIndex) {
                hasArgNoParallelism |= (argFlags & BoundExpression.NO_PARALLELISM) != 0;
                flags |= argFlags & BoundExpression.SERIAL;
            }
        }
        if (!factory.isGroupingSetIndicator()) {
            // no aggregate folds to a constant
            flags |= factory.getConstness(arguments).flagsOf(isAllConstant, isAllFixed) & BoundExpression.RUNTIME_CONSTANT;
        }
        flags |= (isNonDeterministic ? BoundExpression.NON_DETERMINISTIC : 0)
                | (isRandom ? BoundExpression.RANDOM : 0)
                | (isStable ? BoundExpression.STABLE_WITHIN_EXECUTION : 0)
                | (supportsRandomAccess ? 0 : BoundExpression.NO_RANDOM_ACCESS)
                | (hasArgNoParallelism ? BoundExpression.NO_PARALLELISM : 0);
        if (isArrayElemAggregateFactory(factory)) {
            flags |= BoundExpression.ORDER_SENSITIVE_ACCUMULATION;
        } else if ((flags & BoundExpression.NO_PARALLELISM) == 0
                && isFloatingOrDecimal(resultType)
                && hasFloatingOrDecimalState(factory, flags, arguments)) {
            flags |= BoundExpression.ORDER_SENSITIVE_MERGE;
        }
        return flags;
    }

    private boolean hasFloatingOrDecimalState(FunctionFactory factory, int flags, ObjList<BoundExpression> arguments) {
        if ((flags & BoundExpression.SELF_CONTAINED_STATE) != 0) {
            return true;
        }
        if (!(factory instanceof FilteredAggregateFactory)) {
            return false;
        }
        int stripped = 0;
        FunctionFactory inner = factory;
        while (inner instanceof FilteredAggregateFactory filtered) {
            inner = filtered.getBase().getFactory();
            stripped++;
        }
        final int savedPos = arguments.size();
        arguments.setPos(savedPos - stripped);
        try {
            return (inner.getGroupByFlags(arguments, this) & BoundExpression.SELF_CONTAINED_STATE) != 0;
        } finally {
            arguments.setPos(savedPos);
        }
    }

    private ConstantExpression copyConstant(ConstantExpression src, int position) {
        final int type = src.getDataType();
        final ConstantExpression copy = switch (ColumnType.tagOf(type)) {
            case ColumnType.TIMESTAMP -> ctx.planNodes.constants.next().ofTimestamp(src.getLongValue(), type, position);
            case ColumnType.STRING -> ctx.planNodes.constants.next().ofString(src.getStrValue(), position);
            case ColumnType.SYMBOL -> ctx.planNodes.constants.next().ofSymbol(src.getStrValue(), position);
            case ColumnType.VARCHAR -> ctx.planNodes.constants.next().ofVarchar(src.getVarcharValue(), position);
            case ColumnType.BYTE -> ctx.planNodes.constants.next().ofByte(src.getByteValue(), position);
            case ColumnType.SHORT -> ctx.planNodes.constants.next().ofShort(src.getShortValue(), position);
            case ColumnType.DATE -> ctx.planNodes.constants.next().ofDate(src.getLongValue(), position);
            case ColumnType.IPv4 -> ctx.planNodes.constants.next().ofIPv4(src.getIntValue(), position);
            case ColumnType.CHAR -> ctx.planNodes.constants.next().ofChar(src.getCharValue(), position);
            case ColumnType.BOOLEAN -> ctx.planNodes.constants.next().ofBoolean(src.getBooleanValue(), position);
            case ColumnType.INT -> ctx.planNodes.constants.next().ofInt(src.getIntValue(), position);
            case ColumnType.LONG -> ctx.planNodes.constants.next().ofLong(src.getLongValue(), position);
            case ColumnType.LONG256 -> ctx.planNodes.constants.next().ofLong256(src.getLong256Value(), position);
            case ColumnType.UUID ->
                    ctx.planNodes.constants.next().ofUuid(src.getLong128Lo(), src.getLong128Hi(), position);
            case ColumnType.LONG128 ->
                    ctx.planNodes.constants.next().ofLong128(src.getLong128Lo(), src.getLong128Hi(), position);
            case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    ctx.planNodes.constants.next().ofGeoHash(src.getLongValue(), type, position);
            case ColumnType.FLOAT -> ctx.planNodes.constants.next().ofFloat(src.getFloatValue(), position);
            case ColumnType.DOUBLE -> ctx.planNodes.constants.next().ofDouble(src.getDoubleValue(), position);
            case ColumnType.NULL -> ctx.planNodes.constants.next().ofNull(position);
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    ctx.planNodes.constants.next().ofDecimal(type, src.getDecimalHh(), src.getDecimalHl(), src.getDecimalLh(), src.getLongValue(), position);
            case ColumnType.INTERVAL ->
                    ctx.planNodes.constants.next().ofInterval(src.getLongValue(), src.getIntervalHi(), type, position);
            case ColumnType.BINARY -> ctx.planNodes.constants.next().ofBinaryNull(position);
            default -> throw new IllegalStateException("unexpected constant type");
        };
        return copy.withAdministrativeFact(src.getAdministrativeFact());
    }

    /**
     * Builds the bound description of a call over coerced arguments, validating via the factory's bind-time
     * methods and folding compile-time constant scalar calls.
     */
    private BoundExpression createBoundCall(
            FunctionFactoryDescriptor overload,
            CharSequence name,
            int position,
            CallRole role,
            boolean isSetOperation,
            @Nullable IntList positions
    ) throws SqlException {
        final FunctionFactory factory = overload.getFactory();
        int temporalFold = TemporalLiteralBinder.FOLD_NONE;
        if (overload.isIntrinsic()) {
            temporalLiteralBinder.validateTimestampText(overload, name);
            temporalFold = temporalLiteralBinder.canonicalizeTemporalComparison(overload, name, positions, frame.executionContext);
        }
        IntervalSearch intervalSearch = null;
        boolean isEmptyIntervalIn = false;
        if (temporalFold == TemporalLiteralBinder.FOLD_NONE && TemporalLiteralBinder.isIntervalSearch(overload, arguments)) {
            intervalSearch = temporalLiteralBinder.resolveIntervalSearch(positions, frame.executionContext);
            if (intervalSearch == null) {
                temporalFold = TemporalLiteralBinder.FOLD_FALSE;
                isEmptyIntervalIn = true;
            }
        }
        if (temporalFold != TemporalLiteralBinder.FOLD_NONE) {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                recordFoldedReferences(arguments.getQuick(i));
            }
            if (isEmptyIntervalIn) {
                argumentPositions.clear();
                if (positions != null) {
                    argumentPositions.addAll(positions);
                }
                final ConstantExpression folded = ctx.planNodes.constants.next()
                        .ofBoolean(false, position);
                final FunctionExpression source = describeCall(
                        overload,
                        name,
                        folded.getDataType(),
                        folded.getFunctionFlags(),
                        position
                );
                if (isSetOperation && SqlKeywords.isInKeyword(name)) {
                    source.markSetOperation();
                }
                return markSource(folded, source);
            }
            return ctx.planNodes.constants.next()
                    .ofBoolean(temporalFold == TemporalLiteralBinder.FOLD_TRUE, position)
                    .markLiteral()
                    .withAdministrativeFact(firstAdministrativeArgument());
        }
        final int count = arguments.size();
        final int signatureCount = overload.getSigArgCount();
        final boolean isVariadic = signatureCount > 0
                && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(signatureCount - 1)) == ColumnType.VAR_ARG;
        if (isVariadic ? count < signatureCount - 1 : count != signatureCount) {
            throw new IllegalStateException("selected function arity has changed");
        }
        for (int i = 0; i < count; i++) {
            final int type = arguments.getQuick(i).getDataType();
            final int tag = ColumnType.tagOf(type);
            final int signatureFlags = overload.getArgTypeWithFlags(Math.min(i, signatureCount - 1));
            final int signatureType = FunctionFactoryDescriptor.toTypeTag(signatureFlags);
            if (tag == ColumnType.ARRAY && !FunctionFactoryDescriptor.isArray(signatureFlags)
                    && signatureType != ColumnType.VAR_ARG && !overload.isArrayElementWiseScalar()) {
                throw new IllegalStateException("bound argument does not match its function");
            }
        }
        if (intervalSearch != null) {
            temporalLiteralBinder.attachIntervalSearch(1, intervalSearch);
        }
        validateCursorColumns(factory, count);
        argumentPositions.clear();
        if (positions != null) {
            argumentPositions.addAll(positions);
        }
        if (isPolicyBinding) {
            resolver.convertPolicyTextBound(resolution, overload, arguments);
        } else {
            resolver.convertTemporalTextBound(resolution, overload, arguments);
        }
        captureImplicitConversionsBound(argumentPositions);

        final SqlExecutionContext executionContext = frame.executionContext;
        final CairoConfiguration config = resolver.getConfiguration();
        final ObjList<BoundExpression> callArgs = count == 0 ? null : arguments;
        final IntList callPos = count == 0 ? null : argumentPositions;

        final BoundExpression expression;
        if (factory.isCursor() || (!factory.isWindow() && !factory.isGroupBy() && isCursorReturnType(factory))) {
            resolver.checkRequirementsBound(overload, position, name, executionContext);
            bindScalarOrAggregateCall(factory, position, callArgs, callPos, config);
            final int flags = computeCursorFlags(factory, arguments);
            resolver.recordRequirementsBound(overload, position, name, (flags & BoundExpression.NON_DETERMINISTIC) != 0, executionContext);
            expression = describeCall(overload, name, ColumnType.CURSOR, flags, position);
        } else if (role == CallRole.WINDOW_ROOT || factory.isWindow()) {
            if (!factory.isWindow()) {
                throw SqlException.$(position, "non-window function called in window context");
            }
            resolver.checkRequirementsBound(overload, position, name, executionContext);
            final int type = resolveResultType(factory, position, callArgs, callPos, config);
            final int winFlags = bindWindowCall(factory, position, callArgs, callPos, executionContext.getWindowContext(), config);
            if (role == CallRole.WINDOW_ROOT && frame.nestedWindowPosition >= 0) {
                throw SqlException.emptyWindowContext(frame.nestedWindowPosition);
            }
            final int flags = computeWindowFlags(factory, winFlags, executionContext.getWindowContext(), arguments);
            resolver.recordRequirementsBound(overload, position, name, (flags & BoundExpression.NON_DETERMINISTIC) != 0, executionContext);
            expression = describeCall(overload, name, type, flags, position);
        } else if (factory.isGroupBy()) {
            resolver.checkRequirementsBound(overload, position, name, executionContext);
            final int type = resolveResultType(factory, position, callArgs, callPos, config);
            bindScalarOrAggregateCall(factory, position, callArgs, callPos, config);
            final int flags = computeGroupByFlags(overload, factory, type, arguments);
            resolver.recordRequirementsBound(overload, position, name, (flags & BoundExpression.NON_DETERMINISTIC) != 0, executionContext);
            expression = describeCall(overload, name, type, flags, position);
        } else {
            final BitSet discarded = factory.markDiscardedArguments(arguments, discardedArguments) ? discardedArguments : null;
            final int constnessFlags = computeScalarConstness(factory, arguments, discarded);
            final boolean isPreChecked = (constnessFlags & BoundExpression.CONSTANT) == 0;
            if (isPreChecked) {
                resolver.checkRequirementsBound(overload, position, name, executionContext);
            }
            final int type = resolveResultType(factory, position, callArgs, callPos, config);
            final BoundExpression simplified = bindScalarOrAggregateCall(factory, position, callArgs, callPos, config);
            if (simplified != null && !isCallKeptForAdminFact(factory, simplified)) {
                if (!isPreChecked) {
                    resolver.checkRequirementsBound(overload, position, name, executionContext);
                }
                resolver.recordRequirementsBound(
                        overload,
                        position,
                        name,
                        (simplified.getFunctionFlags() & BoundExpression.NON_DETERMINISTIC) != 0,
                        executionContext
                );
                expression = finishSimplifiedCall(overload, name, position, simplified);
            } else {
                final int flags = computeScalarFlags(overload, type, constnessFlags, arguments, discarded);
                if ((flags & BoundExpression.CONSTANT) != 0 && isFoldableConstantType(type)) {
                    assert !isPreChecked;
                    try (Function folded = ctx.functionInstantiator.evaluateConstantCall(
                            overload, position, name, callArgs, callPos, frame.input, executionContext
                    )) {
                        if (folded instanceof ConstantFunction && canMaterializeConstant(folded)) {
                            for (int i = 0, n = arguments.size(); i < n; i++) {
                                arguments.getQuick(i).walk(foldedReferenceRecorder);
                            }
                            expression = markSource(
                                    constant(folded, position),
                                    describeCall(overload, name, folded.getType(), FunctionFlags.of(folded), position)
                            );
                        } else {
                            resolver.checkRequirementsBound(overload, position, name, executionContext);
                            final int foldedFlags = FunctionFlags.of(folded);
                            resolver.recordRequirementsBound(
                                    overload,
                                    position,
                                    name,
                                    (foldedFlags & BoundExpression.NON_DETERMINISTIC) != 0,
                                    executionContext
                            );
                            expression = describeCall(overload, name, folded.getType(), foldedFlags, position);
                        }
                    }
                } else {
                    if (!isPreChecked) {
                        resolver.checkRequirementsBound(overload, position, name, executionContext);
                    }
                    resolver.recordRequirementsBound(
                            overload,
                            position,
                            name,
                            (flags & BoundExpression.NON_DETERMINISTIC) != 0,
                            executionContext
                    );
                    expression = describeCall(overload, name, type, flags, position);
                }
            }
        }
        return finishCall(name, role, isSetOperation, expression);
    }

    private BoundExpression createColumn(ExpressionNode node, int foundIndex) throws SqlException {
        final OutputSchema input = frame.input;
        if (foundIndex == -1) {
            final BoundExpression outer = createOuterColumn(node);
            if (outer != null) {
                return outer;
            }
        }
        final int index = checkColumn(node, foundIndex, input, frame.inputAlias);
        final int type = input.getColumnType(index);
        FunctionResolver.validateColumnType(node.position, type);
        final int columnId = input.getColumnId(index);
        return ctx.planNodes.columns.next().of(columnId, type, node.position);
    }

    private boolean isCursorReturnType(FunctionFactory factory) {
        argumentTypes.clear();
        for (int i = 0, n = arguments.size(); i < n; i++) {
            argumentTypes.add(arguments.getQuick(i).getDataType());
        }
        return ColumnType.isCursor(factory.getResultType(argumentTypes));
    }

    /**
     * Compiles a sub-query in the arguments of a table-function call while the call binds, as a PIVOT IN sub-query
     * compiles. The sub-query compiles outside a view's PIVOT IN sub-query, as {@link #bindSubquery} binds one;
     * code generation rejects what it admitted only where it takes the source.
     */
    private CursorExpression createCompiledCursor(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
        final SqlExecutionContext.TableFunctionView previousTableFunctionView = executionContext.getTableFunctionView();
        final ExpressionNode previousActiveView = enterSubqueryView(node.queryModel, executionContext);
        try {
            return nextCursor().of(subqueryCompiler.compileSubquery(node.queryModel, node.position, executionContext), node.position);
        } finally {
            exitSubqueryView(previousActiveView, previousTableFunctionView, wasViewMetadataSubquery, executionContext);
        }
    }

    private BoundExpression createConstant(int position, CharSequence token, SqlExecutionContext executionContext) throws SqlException {
        try (Function function = resolver.createConstant(position, token, executionContext)) {
            if (function instanceof TypeConstant) {
                return type(function, position);
            }
            return literal(function, position, token);
        }
    }

    private CursorExpression createCursor(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        if (frame.role == BindingRole.TABLE_FUNCTION) {
            return createCompiledCursor(node, executionContext);
        }
        final BindScope scope = ctx.scope();
        final Subquery subquery;
        if (node == frame.boundLowerBoundNode) {
            subquery = frame.boundLowerBound;
            frame.boundLowerBound = null;
            frame.boundLowerBoundNode = null;
        } else {
            subquery = bindSubquery(node, executionContext);
        }
        final CursorExpression cursor = nextCursor().of(subquery, node.position);
        final BindScope.SampleByScope sampleBy = scope.sampleByOrNull();
        if (sampleBy != null
                && (node.queryModel == sampleBy.timestampFromSubquery || node.queryModel == sampleBy.timestampToSubquery)
                && isTimestampConvertible(subquery.getRoot().getOutput(), sampleBy.timestampSubqueryType)) {
            return nextCursor().ofScalar(cursor, sampleBy.timestampSubqueryType,
                    BoundExpression.RUNTIME_CONSTANT | cursor.getFunctionFlags() & BoundExpression.STABLE_WITHIN_EXECUTION);
        }
        return cursor;
    }

    private @Nullable OuterColumnExpression createOuterColumn(ExpressionNode node) {
        final long found = findOuterColumn(node);
        if (found == -1) {
            return null;
        }
        final BindScope.OuterScope outerScope = ctx.scope().outer();
        final OutputSchema outer = outerScope.scopes.getQuick(Numbers.decodeHighInt(found));
        final int index = Numbers.decodeLowInt(found);
        final int columnId = outer.getColumnId(index);
        final int type = outer.getColumnType(index);
        outerScope.columnIds.add(columnId);
        return ctx.planNodes.outerColumns.next().of(columnId, type, node.position, outer.isSymbolTableStatic(index));
    }

    private BindVariableExpression createParameter(ExpressionNode node) throws SqlException {
        final int dataType;
        final boolean isPredefined;
        if (node.token.charAt(0) == ':') {
            final BindVariableService service = frame.executionContext.getBindVariableService();
            if (service == null) {
                throw SqlException.$(0, "bind variable service is not provided");
            }
            final Function existing = service.getFunction(node.token);
            if (existing == null) {
                throw SqlException.position(node.position).put("undefined bind variable: ").put(node.token);
            }
            dataType = existing.getType();
            isPredefined = true;
        } else {
            final int index = FunctionResolver.bindVariableIndex(node.position, node.token);
            final BindVariableService service = frame.executionContext.getBindVariableService();
            if (service == null) {
                throw SqlException.$(0, "bind variable service is not provided");
            }
            final Function existing = service.getFunction(index);
            if (existing == null || existing.isUndefined()) {
                dataType = ColumnType.UNDEFINED;
                isPredefined = false;
                inferredBindIndices.add(index);
            } else {
                dataType = existing.getType();
                isPredefined = !inferredBindIndices.contains(index);
            }
        }
        final BindVariableExpression parameter = ctx.planNodes.parameters.next().of(
                node.token, dataType, BIND_VARIABLE_FLAGS, node.position
        );
        return isPredefined ? parameter.markPredefined() : parameter;
    }

    /**
     * Binds a sub-query: as the column of the join step that publishes its value when its block joins it, see
     * {@link #addValueSubquery}, otherwise as its cursor. A frame whose input lacks that column, which no clause of the
     * block that joins it binds in, binds it as a cursor, which then reads no column of the block.
     */
    private BoundExpression createQuery(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final int value = valueSubqueryIndex(node.queryModel);
        final int columnId = value > -1 ? valueSubqueryColumnIds.getQuick(value) : -1;
        final int index = columnId > -1 ? frame.input.getColumnIndexById(columnId) : -1;
        if (index > -1) {
            return ctx.planNodes.columns.next().of(columnId, frame.input.getColumnType(index), node.position);
        }
        return createCursor(node, executionContext);
    }

    /**
     * Describes the call the binder resolves now over its bound arguments. A call whose factory needs the Enterprise
     * security context of the caller records the fact, as the resolver admitted it, on its description, and every
     * fold that evaluates the call records it on the constant it makes, see
     * {@link ConstantExpression#getAdministrativeFact()}: binding admits such a call in a sub-query nested in a view's
     * PIVOT IN subquery, see {@link #bindSubquery}, and code generation rejects it where it builds the
     * description while it generates that subquery, see {@link RequirementFact#firstAdministrative}.
     */
    private FunctionExpression describeCall(FunctionFactoryDescriptor overload, CharSequence name, int type, int flags, int position) {
        final FunctionExpression call = MonotonicTimestampFunctionFactory.recordOrderFacts(
                ctx.planNodes.functions.next().of(overload, arguments, argumentPositions, type, flags, position), constantArguments);
        if (isPolicyBinding) {
            call.markPolicyPredicate();
        }
        if ((overload.getFactory().getExecutionRequirements() & SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
            call.setAdministrativeFact(RequirementFact.administrative(name, resolver.getRequirementPosition(position), false));
        }
        return call;
    }

    /**
     * Makes a frame current for a root that binds in {@code role} over {@code input}: a root that binds while another
     * does, the root of a sub-query of an expression, binds in a frame above it.
     * <p>
     * A root begins only where no call of the enclosing root is resolving: before the enclosing root's walk, as the
     * BETWEEN lower bound does, or at a QUERY leaf, which the walk visits before the call over it resolves. Frames share
     * the scratch of the call resolving now, {@code arguments}, {@code argumentPositions}, and {@code callPositions}:
     * each call refills it, so the calls of a nested root would overwrite the scratch of a call resolving around them.
     */
    private void enterFrame(BindingRole role, OutputSchema input, CharSequence inputAlias, SqlExecutionContext executionContext) {
        assert !isCallResolving : "a root begins while a call resolves";
        if (frameCount == frames.size()) {
            frames.add(new ExpressionFrame());
        }
        frame = frames.getQuick(frameCount++).of(role, input, inputAlias, executionContext);
        peakFrameCount = Math.max(peakFrameCount, frameCount);
    }

    private void exitFrame() {
        frame.clear();
        frameCount--;
        frame = frameCount > 0 ? frames.getQuick(frameCount - 1) : null;
    }

    /**
     * The column the literal names in the innermost enclosing lateral scope that defines it, as
     * {@link Numbers#encodeLowHighInts} of its index in that scope and the scope's index in
     * {@link BindScope.OuterScope#scopes}, or -1.
     */
    private long findOuterColumn(ExpressionNode node) {
        final BindScope.OuterScope outer = ctx.scope().outerOrNull();
        if (outer == null) {
            return -1;
        }
        final ObjList<OutputSchema> outerScopes = outer.scopes;
        for (int i = outerScopes.size() - 1; i > -1; i--) {
            if (outer.isHidden(i)) {
                continue;
            }
            final int index = findColumn(node, outerScopes.getQuick(i), null);
            if (index > -1) {
                return Numbers.encodeLowHighInts(index, i);
            }
        }
        return -1;
    }

    private BoundExpression finishCall(CharSequence name, CallRole role, boolean isSetOperation, BoundExpression expression) {
        if (isSetOperation && expression instanceof FunctionExpression call && SqlKeywords.isInKeyword(name)) {
            call.markSetOperation();
        }
        return role == CallRole.PROJECTED_OFFSET && expression instanceof FunctionExpression call
                ? ctx.planNodes.functions.next().ofProjectedOffset(call) : expression;
    }

    private BoundExpression finishSimplifiedCall(
            FunctionFactoryDescriptor overload,
            CharSequence name,
            int position,
            BoundExpression simplified
    ) {
        final boolean isTrackingViewSubqueries = ctx.isViewDefinitionCompile && ctx.valueSubqueryDepth == 0;
        if (arguments.indexOf(simplified) >= 0) {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                final BoundExpression arg = arguments.getQuick(i);
                if (arg != simplified) {
                    arg.walk(foldedReferenceRecorder);
                }
            }
            BoundExpression result = simplified;
            if (simplified instanceof ConstantExpression constant) {
                RequirementFact fact = firstAdministrativeArgument();
                final int requirements = overload.getFactory().getExecutionRequirements();
                if (fact == null
                        && (requirements & SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
                    fact = RequirementFact.administrative(name, resolver.getRequirementPosition(position), false);
                }
                if (fact != null && constant.getAdministrativeFact() != fact) {
                    result = ctx.planNodes.constants.next()
                            .of(constant, constant.getSource())
                            .withAdministrativeFact(fact);
                    result.copyFoldedSubqueriesFrom(constant);
                }
            }
            if (isTrackingViewSubqueries) {
                recordDroppedSubqueries(result, simplified);
            }
            return result;
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            arguments.getQuick(i).walk(foldedReferenceRecorder);
        }
        final BoundExpression result = simplified instanceof ConstantExpression constant
                ? markSource(constant, describeCall(overload, name, constant.getDataType(), constant.getFunctionFlags(), position))
                : simplified;
        if (isTrackingViewSubqueries) {
            recordDroppedSubqueries(result, null);
        }
        return result;
    }

    private void recordDroppedSubqueries(BoundExpression target, @Nullable BoundExpression keptArgument) {
        foldedSubqueryTarget = target;
        try {
            for (int i = 0, n = arguments.size(); i < n; i++) {
                final BoundExpression arg = arguments.getQuick(i);
                if (arg != keptArgument) {
                    arg.walk(foldedSubqueryCollector);
                }
            }
        } finally {
            foldedSubqueryTarget = null;
        }
    }

    /**
     * The administrative fact of the first call code generation builds for the arguments of the call the binder
     * resolves now, see {@link RequirementFact#firstAdministrative}, or null.
     */
    private RequirementFact firstAdministrativeArgument() {
        for (int i = arguments.size() - 1; i > -1; i--) {
            final RequirementFact fact = RequirementFact.firstAdministrative(arguments.getQuick(i));
            if (fact != null) {
                return fact;
            }
        }
        return null;
    }

    /**
     * Whether every overload of the named function declares that it ignores its arguments, see
     * {@link FunctionFactory#isArgumentIgnoring()}.
     */
    private boolean isArgumentIgnoring(CharSequence name) {
        final ObjList<FunctionFactoryDescriptor> overloads = resolver.getFunctionFactoryCache().getOverloadList(name);
        if (overloads == null || overloads.size() == 0) {
            return false;
        }
        for (int i = 0, n = overloads.size(); i < n; i++) {
            if (!overloads.getQuick(i).getFactory().isArgumentIgnoring()) {
                return false;
            }
        }
        return true;
    }

    private boolean isAstRewritable() {
        final ObjList<ExpressionNode> replacementNodes = frame.replacementNodes;
        return replacementNodes == null || replacementNodes.size() == 0;
    }

    /**
     * Whether the root binds on its own and over no columns, see {@link BindingRole#STANDALONE}.
     */
    private boolean isStandaloneRole() {
        return frame.role == BindingRole.STANDALONE || frame.role == BindingRole.TABLE_FUNCTION;
    }

    private boolean isWindowArgument(ExpressionNode node) {
        final ExpressionNode windowRoot = windowRoot();
        if (windowRoot == null) {
            return false;
        }
        if (windowRoot.paramCount < 3) {
            return windowRoot.lhs == node || windowRoot.rhs == node;
        }
        return windowRoot.args.indexOf(node) >= 0;
    }

    /**
     * The constant a literal binds as; a floating-point one keeps the text it is spelled in.
     */
    private ConstantExpression literal(Function function, int position, CharSequence token) {
        final ConstantExpression constant = constant(function, position).markLiteral(null);
        final int tag = ColumnType.tagOf(constant.getDataType());
        return token != null && (tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT) ? constant.withLiteralText(Chars.toString(token)) : constant;
    }

    private boolean isCallKeptForAdminFact(FunctionFactory factory, BoundExpression simplified) {
        if (simplified instanceof ConstantExpression) {
            return false;
        }
        if ((factory.getExecutionRequirements() & SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
            return true;
        }
        for (int i = 0, n = arguments.size(); i < n; i++) {
            final BoundExpression arg = arguments.getQuick(i);
            if (arg != simplified && RequirementFact.firstAdministrative(arg) != null) {
                return true;
            }
        }
        return false;
    }

    private CursorExpression nextCursor() {
        return ctx.planNodes.cursors.next();
    }

    private void pushExpression(BoundExpression expression, int position) {
        expressionStack.add(expression);
        positionStack.add(position);
    }

    /**
     * Pushes an already-bound expression as the operand at the position: a column checks its input and
     * takes the node's position, anything else stays as bound.
     */
    private BoundExpression pushReplacement(BoundExpression replacement, int position) {
        final OutputSchema input = frame.input;
        if (!(replacement instanceof ColumnExpression column)) {
            return replacement;
        }
        final int index = input.getColumnIndexById(column.getColumnId());
        if (index < 0 || input.getColumnType(index) != column.getDataType()) {
            throw new IllegalStateException("bound expression replacement input has changed");
        }
        return ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), position,
                column.isDirectReference(), column.isCast());
    }

    private BoundExpression resolveCall(ExpressionNode node, int count) throws SqlException {
        if (node.hasAggregateFilter && !isGroupBy(node.token)) {
            throw SqlException.$(node.position, "FILTER requires an aggregate function");
        }
        return resolveCall(node.token, node.position, callRole(node), node.type == ExpressionNode.SET_OPERATION, count, node.hasAggregateFilter, node.isImplicitConjunction);
    }

    /**
     * Resolves the call over its top operands, see {@link #resolveOverOperands}, during which no root may begin, see
     * {@link #enterFrame}.
     */
    private BoundExpression resolveCall(CharSequence name, int position, CallRole role, boolean isSetOperation, int count) throws SqlException {
        return resolveCall(name, position, role, isSetOperation, count, false, false);
    }

    private BoundExpression resolveCall(
            CharSequence name,
            int position,
            CallRole role,
            boolean isSetOperation,
            int count,
            boolean hasAggregateFilter,
            boolean isImplicitConjunction
    ) throws SqlException {
        isCallResolving = true;
        try {
            return resolveOverOperands(name, position, role, isSetOperation, count, hasAggregateFilter, isImplicitConjunction);
        } finally {
            isCallResolving = false;
        }
    }

    /**
     * Resolves the call over its top operands: selects the overload, applies the checks of the call's place in the
     * tree and the argument coercions, then builds its bound description or folds compile-time constants.
     */
    private BoundExpression resolveOverOperands(
            CharSequence name,
            int position,
            CallRole role,
            boolean isSetOperation,
            int count,
            boolean hasAggregateFilter,
            boolean isImplicitConjunction
    ) throws SqlException {
        beginArguments(count);
        // A float literal's spelling selects its exact DECIMAL cast, as in SQL text.
        final CharSequence literal = count == 2 && arguments.getQuick(0) instanceof ConstantExpression constant ? constant.getLiteralText() : null;
        final int literalPosition = literal != null ? arguments.getQuick(0).getPosition() : 0;
        final ObjList<BoundExpression> args = count > 0 ? arguments : null;
        final IntList positions = count > 0 ? callPositions : null;
        if (count > 0) {
            for (int i = 0; i < count; i++) {
                final BoundExpression arg = arguments.getQuick(i);
                if (arg instanceof FunctionExpression call && call.isAggregate()) {
                    throw SqlException.position(callPositions.getQuick(i)).put("Aggregate function cannot be passed as an argument");
                }
                if (arg instanceof ColumnExpression column && ColumnType.isNull(column.getDataType())) {
                    recordFoldedReference(column.getColumnId(), column.getPosition());
                    arguments.setQuick(i, ctx.planNodes.constants.next().ofNull(column.getPosition()));
                }
            }
            temporalLiteralBinder.typeTimestampComparedOperands(name, frame.executionContext);
        }
        if (role == CallRole.WINDOW_ROOT) {
            validateSubsampleArguments(frame.root, args, positions);
        }
        if (hasAggregateFilter) {
            return createFilteredAggregate(name, position, role, args, positions);
        }
        final FunctionFactoryDescriptor selected;
        if (isImplicitConjunction) {
            resolution.clear();
            selected = resolver.selectConjunctionBound(position, args, positions, ctx.planNodes, frame.executionContext);
        } else {
            final int castFromType = args != null ? args.getQuick(0).getDataType() : ColumnType.UNDEFINED;
            final FunctionExpression symbolText = symbolText(args);
            final BoundExpression symbol = symbolText != null ? symbolText.argumentAt(0) : null;
            final boolean isBatch = frame.executionContext.getQueryEngine() == QueryEngine.BATCH;
            if (isBatch && args != null && positions != null) {
                checkBatchUnsupportedSubqueryCall(name, position, args, positions);
            }
            try {
                resolver.resolveCastOrOverloadBound(
                        resolution,
                        name,
                        position,
                        args,
                        positions,
                        literal,
                        literalPosition,
                        symbol,
                        symbol != null && isSymbolTableStatic(symbol),
                        ctx.planNodes,
                        frame.executionContext
                );
            } catch (SqlException ex) {
                if (isBatch && args != null && positions != null) {
                    throwBatchSubqueryDiagnosticIfApplicable(name, position, args, positions);
                }
                throw ex;
            }
            final BoundExpression cast = resolution.getBoundCast();
            if (cast != null) {
                assert args != null : "a CAST resolves with its arguments";
                return cast == args.getQuick(0)
                        ? returnCastArgument(cast, ColumnType.isArrayWithWeakDims(castFromType) ? cast.getPosition() : position)
                        : cast;
            }
            selected = resolution.getOverload();
        }
        final FunctionFactoryDescriptor overload = isPolicyBinding ? selected.getPolicyVariant() : selected;
        validateFactory(overload, role, position);
        resolver.coerceArgumentsBound(resolution, overload, position, name, args, positions, this, ctx.planNodes, frame.executionContext);
        captureImplicitConversionsBound(positions);
        return createBoundCall(overload, name, position, role, isSetOperation, positions);
    }

    private void checkBatchUnsupportedSubqueryCall(
            CharSequence name,
            int position,
            ObjList<BoundExpression> args,
            IntList positions
    ) throws SqlException {
        final int count = args.size();
        if (SqlKeywords.isExistsKeyword(name) && count == 1 && args.getQuick(0) instanceof CursorExpression) {
            throw SqlException.$(position, "EXISTS sub-query is not supported in this context");
        }
        if (SqlKeywords.isInKeyword(name) && count >= 2) {
            for (int i = 1; i < count; i++) {
                if (args.getQuick(i) instanceof CursorExpression cursor) {
                    final int lhsType = args.getQuick(0).getDataType();
                    if (count == 2 && ColumnType.isSymbol(lhsType)) {
                        return;
                    }
                    if (count > 2) {
                        throw SqlException.$(positions.getQuick(i), "scalar sub-query is not supported inside an IN list");
                    }
                    final OutputSchema cursorOutput = cursor.getPlan().getOutput();
                    int visibleCount = 0;
                    int visibleColumnType = ColumnType.UNDEFINED;
                    for (int j = 0, m = cursorOutput.getColumnCount(); j < m; j++) {
                        if (cursorOutput.isVisible(j)) {
                            visibleCount++;
                            visibleColumnType = cursorOutput.getColumnType(j);
                        }
                    }
                    if (visibleCount != 1) {
                        throw SqlException.$(positions.getQuick(1), "select must provide exactly one column");
                    }
                    if (isSymbolCursorLhsType(lhsType) && isSymbolCursorRhsType(visibleColumnType)) {
                        return;
                    }
                    throw SqlException.$(positions.getQuick(1), "IN (sub-query) is not supported in this context");
                }
            }
        }
    }

    private void throwBatchSubqueryDiagnosticIfApplicable(
            CharSequence name,
            int position,
            ObjList<BoundExpression> args,
            IntList positions
    ) throws SqlException {
        final int count = args.size();
        if ((SqlKeywords.isCastKeyword(name) || Chars.equals(name, "::")) && count == 2
                && args.getQuick(0) instanceof CursorExpression) {
            throw SqlException.$(positions.getQuick(0), "scalar sub-query is not supported inside CAST");
        }
        final boolean isAgg = isGroupBy(name);
        for (int i = 0; i < count; i++) {
            if (isAgg && args.getQuick(i) instanceof CursorExpression) {
                throw SqlException.$(positions.getQuick(i), "scalar sub-query is not supported as an aggregate argument");
            }
        }
    }

    private BoundExpression createFilteredAggregate(
            CharSequence name,
            int position,
            CallRole role,
            ObjList<BoundExpression> args,
            IntList positions
    ) throws SqlException {
        final int last = args.size() - 1;
        BoundExpression predicate = args.getQuick(last);
        final int predicatePosition = positions.getQuick(last);
        if (predicate.getDataType() == ColumnType.UNDEFINED) {
            predicate = FunctionResolver.assignBoundType(predicate, ColumnType.BOOLEAN, ctx.planNodes, frame.executionContext);
        }
        if (predicate.getDataType() != ColumnType.BOOLEAN && predicate.getDataType() != ColumnType.NULL) {
            throw SqlException.$(predicatePosition, "boolean filter condition expected");
        }
        args.setPos(last);
        positions.setPos(last);
        resolver.resolveCastOrOverloadBound(
                resolution,
                name,
                position,
                args,
                positions,
                null,
                0,
                null,
                false,
                ctx.planNodes,
                frame.executionContext
        );
        final FunctionFactoryDescriptor selected = resolution.getOverload();
        final FunctionFactoryDescriptor base = isPolicyBinding ? selected.getPolicyVariant() : selected;
        validateFactory(base, role, position);
        resolver.coerceArgumentsBound(resolution, base, position, name, args, positions, this, ctx.planNodes, frame.executionContext);
        captureImplicitConversionsBound(positions);
        final FunctionFactoryDescriptor filtered = new FunctionFactoryDescriptor(new FilteredAggregateFactory(base));
        args.add(predicate);
        positions.add(predicatePosition);
        return createBoundCall(filtered, name, position, role, false, positions);
    }

    private int resolveResultType(
            FunctionFactory factory,
            int position,
            @Nullable ObjList<BoundExpression> args,
            @Nullable IntList argPositions,
            CairoConfiguration config
    ) throws SqlException {
        try {
            return factory.resolveResultType(position, args, argPositions, config, this);
        } catch (SqlException | ImplicitCastException e) {
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && isPassthroughFactoryError(ce)) {
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            throw SqlException.factoryFailure(position, e);
        }
    }

    private BoundExpression returnCastArgument(BoundExpression argument, int position) {
        // No runtime cast is needed, but diagnostics must retain the CAST's
        // source position without mutating the already captured argument.
        return switch (argument) {
            case ColumnExpression column ->
                    ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), position, false, true);
            case OuterColumnExpression outer -> ctx.planNodes.outerColumns.next().of(
                    outer.getColumnId(), outer.getDataType(), position, outer.isSymbolTableStatic()
            );
            case BindVariableExpression parameter -> {
                final BindVariableExpression copy = ctx.planNodes.parameters.next().of(
                        parameter.getName(), parameter.getDataType(), parameter.getFunctionFlags(), position, false
                );
                if (parameter.isPredefined()) {
                    copy.markPredefined();
                }
                if (parameter.isDynamicType()) {
                    copy.markDynamicType();
                }
                yield copy;
            }
            case FunctionExpression call -> ctx.planNodes.functions.next().of(call, position);
            // a scalar sub-query reports its row-count errors at its own position
            case CursorExpression cursor -> ctx.planNodes.cursors.next().of(cursor);
            case ConstantExpression constant -> copyConstant(constant, position);
            default -> argument;
        };
    }

    /**
     * The first argument of the call when it is the text of a SYMBOL, see {@link FunctionFactory#isSymbolText()}, which
     * the resolver may bind the call over in its place, see {@link FunctionResolver#resolveCastOrOverloadBound}; null
     * for any other first argument.
     */
    private @Nullable FunctionExpression symbolText(@Nullable ObjList<BoundExpression> args) {
        return args != null && arguments.getQuick(0) instanceof FunctionExpression text && text.getOverload().getFactory().isSymbolText()
                ? text : null;
    }

    private TypeExpression type(Function function, int position) {
        return switch (ColumnType.tagOf(function.getType())) {
            case ColumnType.BOOLEAN, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE,
                 ColumnType.TIMESTAMP, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL, ColumnType.CHAR,
                 ColumnType.BYTE, ColumnType.SHORT,
                 ColumnType.DATE, ColumnType.IPv4, ColumnType.ARRAY, ColumnType.UUID, ColumnType.LONG256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.BINARY, ColumnType.INTERVAL, ColumnType.REGCLASS, ColumnType.REGPROCEDURE,
                 ColumnType.ARRAY_STRING,
                 ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    ctx.planNodes.types.next().of(function.getType(), position);
            default -> throw new IllegalStateException("unexpected CAST target type");
        };
    }

    /**
     * The index of the value sub-query of the model in {@link #valueSubqueryModels}, innermost first, or -1.
     */
    private int valueSubqueryIndex(QueryModel model) {
        for (int i = valueSubqueryModels.size() - 1; i > -1; i--) {
            if (valueSubqueryModels.getQuick(i) == model) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Has the factory check the first column of each sub-query among the first {@code count} arguments, see
     * {@link FunctionFactory#validateCursorColumn}. A sub-query without columns has no first column; the factory
     * rejects it as it binds the call, as it does a sub-query of the wrong arity.
     */
    private void validateCursorColumns(FunctionFactory factory, int count) throws SqlException {
        for (int i = 0; i < count; i++) {
            if (arguments.getQuick(i) instanceof CursorExpression cursor && cursor.getPlan().getOutput().getColumnCount() > 0) {
                factory.validateCursorColumn(i, cursor.getPlan().getOutput().getColumnType(0),
                        SqlBinder.getOutputColumnPosition(cursor.getPlan(), 0));
            }
        }
    }

    /**
     * Rejects an overload the call's place in the tree does not admit: an aggregate outside its aggregate root, a
     * non-window function at the window root, a window function outside a window. A window function directly under
     * the window root is reported where the window is bound.
     */
    private void validateFactory(FunctionFactoryDescriptor overload, CallRole role, int position) throws SqlException {
        final FunctionFactory factory = overload.getFactory();
        if (role != CallRole.AGGREGATE_ROOT && role != CallRole.WINDOW_ROOT && factory.isGroupBy()) {
            throw role != CallRole.ROOT
                    ? SqlException.$(position, "Aggregate function cannot be passed as an argument")
                    : frame.role == BindingRole.PREDICATE ? SqlException.$(position, "boolean expression expected")
                      : SqlException.$(position, "aggregate functions are not allowed in this context");
        }
        if (role == CallRole.WINDOW_ROOT && !factory.isWindow()) {
            throw SqlException.$(position, "non-window function called in window context");
        }
        if (role != CallRole.WINDOW_ROOT && role != CallRole.AGGREGATE_ROOT && factory.isWindow()) {
            if (role == CallRole.WINDOW_ARGUMENT) {
                if (frame.nestedWindowPosition < 0) {
                    frame.nestedWindowPosition = position;
                }
                return;
            }
            throw SqlException.emptyWindowContext(position);
        }
        if (role == CallRole.AGGREGATE_ROOT && !factory.isGroupBy() && !isStandaloneRole()
                && frame.role != BindingRole.CLASSIFYING_ROOT
                && !(frame.role == BindingRole.GROUP_BY_EXPRESSION && overload.isArrayElementWiseScalar())) {
            throw new IllegalStateException("aggregate root is bound to a non-aggregate factory");
        }
    }

    private void validateNode(ExpressionNode node) {
        if (node.type == ExpressionNode.QUERY) {
            return;
        }
        if (node.windowExpression != null && node != windowRoot() && !isStandaloneRole()
                || node.type != ExpressionNode.LITERAL && node.type != ExpressionNode.CONSTANT
                && node.type != ExpressionNode.FUNCTION && node.type != ExpressionNode.OPERATION
                && node.type != ExpressionNode.BIND_VARIABLE && node.type != ExpressionNode.MEMBER_ACCESS
                && node.type != ExpressionNode.ARRAY_CONSTRUCTOR && node.type != ExpressionNode.ARRAY_ACCESS
                && (node.type != ExpressionNode.SET_OPERATION
                || !SqlKeywords.isInKeyword(node.token) && !SqlKeywords.isBetweenKeyword(node.token))) {
            throw new IllegalStateException("unexpected expression node type");
        }
    }

    /**
     * Validates, as the SUBSAMPLE window call binds, the arguments the SAMPLE BY binder leaves to it, see
     * {@link SampleByBinder#pendingSubsampleArgument}, and the LTTB gap threshold.
     */
    private void validateSubsampleArguments(ExpressionNode node, @Nullable ObjList<BoundExpression> args, @Nullable IntList positions) throws SqlException {
        if (node.windowExpression == null || !node.windowExpression.isSubsampleKeepFlag() || args == null) {
            return;
        }
        final ExpressionNode subsample = node.windowExpression.getPendingSubsample();
        final SampleByBinder.SubsampleMethod method = SampleByBinder.SubsampleMethod.of(subsample.token);
        assert method != null : "pending SUBSAMPLE argument of an unknown method";
        final int pendingIndex = SampleByBinder.pendingSubsampleArgument(subsample, method);
        switch (method) {
            case UNIFORM -> {
                if (pendingIndex == 0) {
                    validateSubsamplePositionTarget(args.getQuick(0), positions.getQuick(0), false);
                }
            }
            case CADENCE -> {
                if (pendingIndex == 0) {
                    validateSubsamplePositionTarget(args.getQuick(0), positions.getQuick(0), true);
                }
                if (args.size() == 2 && pendingIndex >= 0) {
                    validateSubsampleCadenceSeed(args.getQuick(1), positions.getQuick(1));
                }
            }
            case EXTREMA, LTTB -> {
                if (pendingIndex == 1) {
                    validateSubsamplePositionTarget(args.getQuick(2), positions.getQuick(2), false);
                }
                if (method == SampleByBinder.SubsampleMethod.LTTB && subsample.paramCount == 3) {
                    SubsampleValidator.validateLttbGapOrThrow(subsample.args.getQuick(2));
                }
            }
            case SDT -> {
                if (pendingIndex == 1) {
                    validateSubsampleSdtCompdev(args.getQuick(2), positions.getQuick(2));
                }
            }
        }
    }

    private ExpressionNode windowRoot() {
        return frame.role == BindingRole.WINDOW ? frame.root : null;
    }

    /**
     * The index {@link #findColumn} found for the column the node names, or the error of a column it did not find. An
     * input of no columns, which a clause that reads none binds over, has no table that a qualifier could name, so any
     * name it does not find is an unknown column.
     */
    static int checkColumn(ExpressionNode node, int index, OutputSchema input, CharSequence inputAlias) throws SqlException {
        if (index == OutputSchema.COLUMN_AMBIGUOUS) {
            throw SqlException.ambiguousColumn(node.position, node.token);
        }
        if (index < 0) {
            if (input.getColumnCount() > 0 && hasUnknownQualifier(node, input, inputAlias)) {
                throw invalidQualifier(node.position);
            }
            throw SqlException.invalidColumn(node.position, node.token);
        }
        return index;
    }

    /**
     * The index of the input column the literal names, or -1. A quoted name names the column it spells out in full
     * when the input has one, whatever dots it holds; otherwise, as an unquoted name, its last dot separates a table
     * qualifier from the column name.
     */
    static int findColumn(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        final CharSequence name = node.token;
        final int dot = qualifierEnd(node, input);
        if (dot < 0) {
            return getColumnIndexQuiet(input, null, 0, 0, name, 0, name.length());
        }
        return findQualifiedColumn(name, dot, input, inputAlias);
    }

    /**
     * Whether the literal qualifies its name with a table that is not {@code input}'s.
     */
    static boolean hasUnknownQualifier(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        final int dot = qualifierEnd(node, input);
        if (dot < 0) {
            return false;
        }
        return input.hasColumnQualifiers()
                ? !QualifiedNames.hasColumnQualifier(input, node.token, dot)
                : !QualifiedNames.qualifierEqualsIgnoreCase(node.token, dot, inputAlias);
    }

    /**
     * The column of {@code input} that a dotted name names as a qualified name, even where a column of {@code input}
     * holds the whole name, see {@link #qualifierEnd}; -1 for a name without a dot or a column it does not find.
     */
    static int findQualifiedColumn(CharSequence name, OutputSchema input, CharSequence inputAlias) {
        final int dot = Chars.indexOfLastUnquoted(name, '.');
        return dot < 0 ? -1 : findQualifiedColumn(name, dot, input, inputAlias);
    }

    /**
     * The error of a name whose table qualifier names no table of its input.
     */
    static SqlException invalidQualifier(int position) {
        return SqlException.$(position, "Invalid table name or alias");
    }

    /**
     * Whether a whole-quoted dotted name, such as {@code "t.v"}, names a column of {@code input} as a qualified name,
     * which makes it an input column before it is a SELECT alias of the same spelling.
     */
    static boolean isQualifiedInputColumn(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        return node.isQuoted && qualifierEnd(node, input) >= 0 && findColumn(node, input, inputAlias) >= 0;
    }

    /**
     * Marks the constant a fold made of {@code source}: it keeps the administrative fact of the first call the fold
     * evaluated, and a literal stays a literal over the operator call it folds, see
     * {@link ConstantExpression#getSource()}.
     */
    static ConstantExpression markSource(ConstantExpression folded, BoundExpression source) {
        folded.withAdministrativeFact(RequirementFact.firstAdministrative(source));
        if (source instanceof ConstantExpression constant) {
            if (constant.isLiteral()) {
                return folded.markLiteral(constant.getSource());
            }
            return folded.withSource(constant.getSource());
        }
        if (source instanceof FunctionExpression call) {
            if (isLiteral(call)) {
                return folded.markLiteral(call);
            }
            return folded.withSource(call);
        }
        return folded;
    }

    /**
     * The index of the dot that separates a literal's table qualifier from its column name, or -1 when the literal has
     * none. A quoted name has none, whatever dots it holds, where it names a column of {@code columns} in full, as
     * {@link #findColumn} resolves it, or where {@code columns} is null, which a caller passes when it matches the name
     * against output aliases. Otherwise the last dot outside quotes separates the qualifier.
     */
    static int qualifierEnd(ExpressionNode node, @Nullable OutputSchema columns) {
        final CharSequence name = node.token;
        final int dot = Chars.indexOfLastUnquoted(name, '.');
        return dot >= 0 && node.isQuoted && (columns == null || getColumnIndexQuiet(columns, null, 0, 0, name, 0, name.length()) >= 0) ? -1 : dot;
    }

    static int resolveColumn(ExpressionNode node, OutputSchema input, CharSequence inputAlias) throws SqlException {
        return checkColumn(node, findColumn(node, input, inputAlias), input, inputAlias);
    }

    static void validateSubsampleCadenceSeed(BoundExpression expression, int position) throws SqlException {
        if (expression instanceof ConstantExpression constant) {
            SubsampleValidator.validateCadenceSeedOrThrow(constant, position);
            return;
        }
        if (ColumnType.isNull(expression.getDataType())) {
            return;
        }
        if (!expression.isConstantOrRuntimeConstant()) {
            throw SqlException.$(position, "seed must be a constant, bind variable, or NULL");
        }
        if (expression.isConstant()) {
            throw SqlException.$(position, "integer or NULL expected for seed");
        }
    }

    static void validateSubsamplePositionTarget(BoundExpression expression, int position, boolean isCadence) throws SqlException {
        if (expression instanceof ConstantExpression constant) {
            SubsampleValidator.validatePositionTargetOrThrow(constant, position, isCadence);
            return;
        }
        if (!expression.isConstantOrRuntimeConstant()) {
            throw SqlException.$(position, isCadence ? "stride" : "target point count")
                    .put(" must be a constant or bind variable");
        }
        if (expression.isConstant()) {
            throw SqlException.$(position, isCadence ? "integer expected for stride" : "integer expected for target point count");
        }
    }

    static void validateSubsampleSdtCompdev(BoundExpression expression, int position) throws SqlException {
        if (expression instanceof ConstantExpression constant) {
            SubsampleValidator.validateSdtCompdev(constant, position);
            return;
        }
        throw SqlException.$(position, "SUBSAMPLE sdt requires a constant, non-negative finite compdev");
    }

    /**
     * Binds an expression a clause evaluates once, on its own, see {@link BindingRole#STANDALONE}.
     */
    BoundExpression bindStandalone(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        return bind(node, BindingRole.STANDALONE, ctx.emptySchema, null, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    /**
     * Records the sub-query of a WHERE clause that the clause's block bound before the clause, see
     * {@link #bindValueSubquery}, so that the clause binds the sub-query it reads as a value in its place: the column
     * {@code columnId} of the join step that publishes the value of a correlated one, see
     * {@link Subquery#isCorrelated}, or the cursor of any other.
     */
    void addValueSubquery(QueryModel model, Subquery subquery, int columnId) {
        valueSubqueryModels.add(model);
        valueSubqueries.add(subquery);
        valueSubqueryColumnIds.add(columnId);
        if (columnId > -1 && ctx.expressionRewriter.isPreservingViewSubqueries()) {
            ctx.expressionRewriter.recordValueSubqueryColumn(columnId, subquery);
        }
    }

    /**
     * Binds the query of a sub-query predicate that its block joins, see {@link JoinedSubqueries}, at the block's
     * scope depth, so that it reads the outer scope the caller pushed: it reads tables as the caller or through its
     * view as an expression's sub-query does, see {@link #enterSubqueryView}.
     */
    LogicalPlan bindJoinedSubquery(QueryModel model, SqlBinder binder, SqlExecutionContext executionContext) throws SqlException {
        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
        final SqlExecutionContext.TableFunctionView previousTableFunctionView = executionContext.getTableFunctionView();
        final ExpressionNode previousActiveView = enterSubqueryView(model, executionContext);
        try {
            return binder.bindQuery(model, executionContext);
        } finally {
            exitSubqueryView(previousActiveView, previousTableFunctionView, wasViewMetadataSubquery, executionContext);
        }
    }

    /**
     * Binds the sub-query of an expression. One nested in a view's PIVOT IN subquery runs only the calls, table
     * functions and SHOW statements its generated plan keeps, as one in a column that nothing reads keeps none, so
     * binding admits those that need the Enterprise security context of the caller, here and at every depth below,
     * rather than rejecting them. Each records the fact on what code generation consumes, see {@link #describeCall}
     * and {@link io.questdb.griffin.TableFunctionSources}, and code generation, which generates the subquery with the
     * context flagged again, rejects exactly those it builds or takes, see
     * {@link SqlExecutionRequirements#checkViewMetadataSubquery}.
     */
    Subquery bindSubquery(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final QueryModel model = node.queryModel;
        final int value = valueSubqueryIndex(model);
        if (value > -1 && valueSubqueryColumnIds.getQuick(value) < 0) {
            // its block bound it before the clause, see addValueSubquery()
            return valueSubqueries.getQuick(value);
        }
        if (reusableSubqueryLo < reusableSubqueryHi) {
            if (boundSubqueryModels.getQuick(reusableSubqueryLo) != model) {
                throw new IllegalStateException("join binds the sub-queries of its conditions again in another order");
            }
            return boundSubqueries.getQuick(reusableSubqueryLo++);
        }
        final Subquery subquery = bindValueSubquery(node, null, executionContext);
        boundSubqueries.add(subquery);
        boundSubqueryModels.add(model);
        return subquery;
    }

    /**
     * Binds the sub-query that a WHERE clause reads as a value before its block binds the clause, as
     * {@link #bindSubquery} does, except that its names may read the columns of {@code correlationScope}, the block's
     * inputs, when it is not null, see {@link SubqueryCompiler#bindSubquery}. Its block records it with
     * {@link #addValueSubquery}.
     */
    Subquery bindValueSubquery(ExpressionNode node, @Nullable OutputSchema correlationScope, SqlExecutionContext executionContext)
            throws SqlException {
        final QueryModel model = node.queryModel;
        final int mark = boundSubqueries.size();
        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
        final SqlExecutionContext.TableFunctionView previousTableFunctionView = executionContext.getTableFunctionView();
        final ExpressionNode previousActiveView = enterSubqueryView(model, executionContext);
        try {
            return subqueryCompiler.bindSubquery(model, node.position, correlationScope, executionContext);
        } finally {
            exitSubqueryView(previousActiveView, previousTableFunctionView, wasViewMetadataSubquery, executionContext);
            boundSubqueries.setPos(mark);
            boundSubqueryModels.setPos(mark);
        }
    }

    void detachValueSubquery(Subquery subquery) {
        subqueryCompiler.detachSubquery(subquery);
    }

    /**
     * Scopes view authority for an expression sub-query. A sub-query written in the text of a view whose definition
     * records sub-query reads inherits the enclosing view; any other sub-query (one written by the statement, carried
     * in a statement-declared variable, or written in an earlier-release view) clears {@link BindContext#activeViewExpr}
     * so its scans read as the caller (or through any view the sub-query itself names). The sub-query compiles outside
     * a view's PIVOT IN sub-query, see {@link #bindSubquery}. It returns the view that
     * {@link #exitSubqueryView} restores with the caller's copy of the rest of the state.
     */
    private ExpressionNode enterSubqueryView(QueryModel model, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode previousActiveView = ctx.activeViewExpr;
        final boolean isReadThroughView = previousActiveView != null
                && model.isWrittenInView()
                && TableUtils.getTableFunctionView(previousActiveView, executionContext).definition().hasSubQueryReads();
        if (!isReadThroughView) {
            ctx.activeViewExpr = null;
            if (!model.isWrittenInView()) {
                executionContext.setTableFunctionView(null);
            }
        }
        if (executionContext.isViewMetadataSubquery()) {
            executionContext.setViewMetadataSubquery(false);
        }
        return previousActiveView;
    }

    /**
     * Restores what {@link #enterSubqueryView} changed for a sub-query, to the state the caller saved before it.
     */
    private void exitSubqueryView(@Nullable ExpressionNode previousActiveView, SqlExecutionContext.@Nullable TableFunctionView previousTableFunctionView,
                                  boolean wasViewMetadataSubquery, SqlExecutionContext executionContext) {
        if (wasViewMetadataSubquery) {
            executionContext.setViewMetadataSubquery(true);
        }
        ctx.activeViewExpr = previousActiveView;
        executionContext.setTableFunctionView(previousTableFunctionView);
    }

    /**
     * Records in the bound tree the conversion the resolver inserted at the argument index, see
     * {@link FunctionResolver.Resolution#getConversion}: the call of the conversion over the bound argument and the
     * type it converts to, or the constant a constant conversion folds to.
     */
    void captureImplicitConversionBound(int index, int position, FunctionFactoryDescriptor overload, int targetType) throws SqlException {
        final BoundExpression argument = arguments.getQuick(index);
        if (argument.isConstant()) {
            recordFoldedReferences(argument);
            final RequirementFact administrativeFact = RequirementFact.firstAdministrative(argument);
            if (argument instanceof ConstantExpression constant && constant.isNull() && ColumnType.isSymbolOrStringOrVarchar(targetType)) {
                arguments.setQuick(index, ctx.planNodes.constants.next().ofNullOfType(targetType, position).withAdministrativeFact(administrativeFact));
                return;
            }
            conversionArguments.clear();
            conversionArguments.add(argument);
            conversionArguments.add(ctx.planNodes.types.next().of(targetType, position));
            conversionPositions.clear();
            conversionPositions.add(position);
            conversionPositions.add(position);
            try {
                try (Function folded = ctx.functionInstantiator.evaluateConstantCall(
                        overload, position, overload.getName(), conversionArguments, conversionPositions, frame.input, frame.executionContext
                )) {
                    arguments.setQuick(index, constant(folded, position).withAdministrativeFact(administrativeFact));
                }
            } finally {
                conversionArguments.clear();
                conversionPositions.clear();
            }
            return;
        }
        final FunctionExpression conversion = MonotonicTimestampFunctionFactory.recordOrderFacts(
                ctx.planNodes.functions.next().ofConversion(overload, argument, ctx.planNodes.types.next().of(targetType, position), position),
                constantArguments
        );
        if (isPolicyBinding) {
            conversion.markPolicyPredicate();
        }
        arguments.setQuick(index, conversion);
    }

    /**
     * Ends the reuse that {@link #reuseSubqueries} began from {@code mark}, and forgets the sub-queries bound from
     * {@code mark} on.
     */
    void endSubqueryReuse(int mark) {
        reusableSubqueryLo = 0;
        reusableSubqueryHi = 0;
        boundSubqueries.setPos(mark);
        boundSubqueryModels.setPos(mark);
    }

    /**
     * Binds what follows as a part of an EXPIRE ROWS policy until {@link #exitPolicy}, which every read of a
     * materialized view applies, so that a row value the policy cannot convert reads as NULL rather than failing the
     * read. A call binds the policy variant of its overload, see {@link FunctionFactoryDescriptor#getPolicyVariant},
     * and text a parameter of another type receives converts through a conversion the bound tree records, which reads
     * a value as the conversion outside a policy does and a value that conversion rejects as NULL, see
     * {@link FunctionResolver#convertPolicyTextBound}. Returns whether it bound a policy before, which
     * {@link #exitPolicy} restores.
     */
    boolean enterPolicy() {
        final boolean wasPolicyBinding = isPolicyBinding;
        isPolicyBinding = true;
        return wasPolicyBinding;
    }

    void exitPolicy(boolean wasPolicyBinding) {
        isPolicyBinding = wasPolicyBinding;
    }

    /**
     * The id of the column of the folded reference at {@code index}, see {@link #getFoldedReferenceCount}.
     */
    int getFoldedReferenceColumnId(int index) {
        return Numbers.decodeHighInt(foldedReferences.getQuick(index));
    }

    /**
     * The number of column references the folds of the statement have dropped so far, each at its own index: a mark
     * that later reads start from to see only the references dropped since.
     */
    int getFoldedReferenceCount() {
        return foldedReferences.size();
    }

    /**
     * The text position of the folded reference at {@code index}, see {@link #getFoldedReferenceCount}.
     */
    int getFoldedReferencePosition(int index) {
        return Numbers.decodeLowInt(foldedReferences.getQuick(index));
    }

    /**
     * True when a fold dropped a column of {@code output} from the expressions bound since {@code mark}, see
     * {@link #getFoldedReferenceCount}: an expression reads the column although its plan no longer does.
     */
    boolean hasFoldedColumnSince(int mark, OutputSchema output) {
        for (int i = mark, n = foldedReferences.size(); i < n; i++) {
            if (output.getColumnIndexById(getFoldedReferenceColumnId(i)) >= 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a bare name that names no column of its input reads as a call to the zero-argument function of that
     * name: such a function exists and no enclosing lateral scope defines the name.
     */
    boolean isNoArgCall(ExpressionNode node) {
        return resolver.findNoArgFunction(node.token) && !isOuterScopeColumn(node);
    }

    /**
     * True when the name does not resolve in the input but does in an enclosing lateral scope, see
     * {@link #outerColumnId}.
     */
    boolean isOuterColumn(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        return outerColumnId(node, input, inputAlias) > -1;
    }

    /**
     * True when the name resolves in an enclosing lateral scope.
     */
    boolean isOuterScopeColumn(ExpressionNode node) {
        return outerScopeColumnId(node) > -1;
    }

    /**
     * The id of the outer column the literal reads: the column of the innermost enclosing lateral scope that defines its
     * name, when the name does not resolve in {@code scope}; otherwise -1, as for any other node.
     */
    int outerColumnId(ExpressionNode node, OutputSchema scope, CharSequence scopeAlias) {
        if (node.type != ExpressionNode.LITERAL) {
            return -1;
        }
        final int columnId = outerScopeColumnId(node);
        return columnId > -1 && findColumn(node, scope, scopeAlias) == -1 ? columnId : -1;
    }

    /**
     * The id of the column the name reads in the innermost enclosing lateral scope that defines it, or -1.
     */
    int outerScopeColumnId(ExpressionNode node) {
        final long found = findOuterColumn(node);
        return found == -1 ? -1 : ctx.scope().outer().scopes.getQuick(Numbers.decodeHighInt(found)).getColumnId(Numbers.decodeLowInt(found));
    }

    void pushProjectedOffset(int position, int stride, CharSequence unit) throws SqlException {
        pushExpression(ctx.planNodes.constants.next().ofInt(stride, position).markLiteral(null), position);
        pushExpression(createConstant(position, unit, frame.executionContext), position);
        pushExpression(resolveCall("dateadd", position, CallRole.PROJECTED_OFFSET, false, 3), position);
    }

    void recordFoldedReference(int columnId, int position) {
        foldedReferences.add(Numbers.encodeLowHighInts(position, columnId));
    }

    void recordFoldedReferences(BoundExpression expression) {
        expression.walk(foldedReferenceRecorder);
    }

    /**
     * Makes {@link #bindSubquery} return the sub-queries it bound from {@code mark} on, in the order it bound them,
     * rather than bind their models again, until {@link #endSubqueryReuse}. A join binds its conditions again for
     * reduced join types, see {@code JoinBinder#bindJoinConditions}: their sub-queries come from WHERE alone, as the
     * parser rejects one in ON, and read no column of the join, and binding the conditions again binds the WHERE
     * conjuncts in the same order, which {@link #bindSubquery} checks against the models. Binding the sub-queries again
     * would bind and optimise a sub-query twice for each enclosing join that binds its conditions again: 2^k times
     * under k such joins.
     */
    void reuseSubqueries(int mark) {
        if (reusableSubqueryLo < reusableSubqueryHi) {
            throw new IllegalStateException("join binds its conditions again while another one does");
        }
        reusableSubqueryLo = mark;
        reusableSubqueryHi = boundSubqueries.size();
    }

    /**
     * The mark from which {@link #reuseSubqueries} reuses the sub-queries that {@link #bindSubquery} binds next.
     */
    int subqueryMark() {
        return boundSubqueries.size();
    }

    /**
     * Forgets the value sub-queries added from {@code mark} on, see {@link #addValueSubquery}.
     */
    void truncateValueSubqueries(int mark) {
        valueSubqueryColumnIds.setPos(mark);
        valueSubqueryModels.setPos(mark);
        valueSubqueries.setPos(mark);
    }

    /**
     * The id of the column of the join step that publishes the value of the correlated sub-query of the node, see
     * {@link #addValueSubquery}; -1 for any other node.
     */
    int valueSubqueryColumnId(ExpressionNode node) {
        if (node.type != ExpressionNode.QUERY) {
            return -1;
        }
        final int value = valueSubqueryIndex(node.queryModel);
        return value > -1 ? valueSubqueryColumnIds.getQuick(value) : -1;
    }

    /**
     * The mark from which {@link #truncateValueSubqueries} forgets the value sub-queries added next.
     */
    int valueSubqueryMark() {
        return valueSubqueryModels.size();
    }

    /**
     * The value of {@code expression} when it is a sub-query of one BOOLEAN column, which a predicate reads as its one
     * row's value; {@code expression} itself otherwise.
     */
    BoundExpression toBooleanSubquery(BoundExpression expression) {
        final BoundExpression value = FunctionResolver.maybeWrapBooleanSubquery(expression, ctx.planNodes);
        return value != null ? value : expression;
    }

    void validateSampleByFill(
            FunctionExpression expression,
            CharSequence fillToken,
            int fillPosition,
            ExpressionNode aggregateNode
    ) throws SqlException {
        final FunctionFactory factory = expression.getOverload().getFactory();
        if (!factory.isGroupBy()) {
            throw new IllegalStateException("aggregate expression is not a group-by function");
        }
        final CharSequence unsupportedFill = GroupByUtils.getUnsupportedSampleByFill(factory.getSampleByFlags(), fillToken);
        if (unsupportedFill != null) {
            throw SqlException.$(fillPosition, "support for ").put(unsupportedFill)
                    .put(" fill is not yet implemented [function=").put(aggregateNode)
                    .put(", class=").put(sampleByFunctionClassName(factory)).put(']');
        }
    }

    /**
     * The place of the root a binding binds in its statement, which decides the rules of its calls.
     */
    enum BindingRole {
        AGGREGATE,
        /**
         * A scalar expression whose root call binds as the overload it selects, an aggregate included, rather than
         * failing as an aggregate outside its place: the caller classifies the root from the bound call, so a scalar
         * overload that shares its name with an aggregate classifies as the scalar it is. An aggregate below the root
         * fails as it does in a SCALAR binding.
         */
        CLASSIFYING_ROOT,
        GROUP_BY_EXPRESSION,
        PREDICATE,
        SCALAR,
        /**
         * An expression a clause evaluates once, on its own and over no columns, such as a frame bound or a SUBSAMPLE
         * argument: a column of an enclosing LATERAL scope is no constant, every other name is an unknown column, an
         * aggregate call binds as the aggregate it is, which no constant is, and a window call, its OVER clause aside,
         * binds as a call outside any window.
         */
        STANDALONE,
        /**
         * The cursor call of a table function, which a FROM clause or a SELECT list reads rows from: it binds as a
         * {@link #STANDALONE} expression does, except that a sub-query argument compiles, see
         * {@link FunctionBinder#createCompiledCursor}, and that a call of a SELECT list resolves names over the
         * input of the SELECT, see {@link FunctionBinder#bindStandaloneName}.
         */
        TABLE_FUNCTION,
        UPDATE_ASSIGNMENT,
        WINDOW
    }

    /**
     * The place of a call in the expression tree a binding binds, which decides the factories it admits.
     */
    private enum CallRole {
        AGGREGATE_ROOT,
        ARGUMENT,
        PROJECTED_OFFSET,
        ROOT,
        WINDOW_ARGUMENT,
        WINDOW_ROOT
    }

    /**
     * The state of one root the binder binds: its role, its input, and what the rewrites of its role record.
     */
    static final class ExpressionFrame implements Mutable {
        // the longest list of replacements that replacementIndex() scans at each node of the root
        private static final int MAX_SCANNED_REPLACEMENTS = 16;
        /**
         * The timestamp column references of the root's and_offset predicates: each reads as dateadd of the unit and
         * stride at the same index over the column, and a reference listed more than once nests those calls, the one
         * listed last innermost.
         */
        final ObjList<ExpressionNode> projectedOffsetColumns = new ObjList<>();
        final IntList projectedOffsetStrides = new IntList();
        final ObjList<CharSequence> projectedOffsetUnits = new ObjList<>();
        // the sub-query low bound of a BETWEEN over a native timestamp, which binds before the rest of the root
        Subquery boundLowerBound;
        ExpressionNode boundLowerBoundNode;
        SqlExecutionContext executionContext;
        OutputSchema input;
        CharSequence inputAlias;
        IntHashSet nativeTimestampIds;
        // the position of the first window call among the arguments of the window root, -1 for none
        int nestedWindowPosition = -1;
        ObjList<? extends BoundExpression> replacementColumns;
        ObjList<ExpressionNode> replacementNodes;
        // null for a call over bound arguments
        BindingRole role;
        ExpressionNode root;
        // the index of each replacement node in a list too long to scan, null for a shorter one
        private ObjIntHashMap<ExpressionNode> replacementIndexes;

        @Override
        public void clear() {
            projectedOffsetColumns.clear();
            projectedOffsetStrides.clear();
            projectedOffsetUnits.clear();
            boundLowerBound = null;
            boundLowerBoundNode = null;
            executionContext = null;
            input = null;
            inputAlias = null;
            nativeTimestampIds = null;
            nestedWindowPosition = -1;
            replacementColumns = null;
            replacementIndexes = null;
            replacementNodes = null;
            role = null;
            root = null;
        }

        ExpressionFrame of(BindingRole role, OutputSchema input, CharSequence inputAlias, SqlExecutionContext executionContext) {
            this.role = role;
            this.input = input;
            this.inputAlias = inputAlias;
            this.executionContext = executionContext;
            this.nestedWindowPosition = -1;
            return this;
        }

        /**
         * The index of the first replacement of the node itself, not of an equal one; -1 when there is none.
         */
        int replacementIndex(ExpressionNode node) {
            if (replacementIndexes != null) {
                return replacementIndexes.get(node);
            }
            if (replacementNodes != null) {
                for (int i = 0, n = replacementNodes.size(); i < n; i++) {
                    if (replacementNodes.getQuick(i) == node) {
                        return i;
                    }
                }
            }
            return -1;
        }

        void setReplacements(ObjList<ExpressionNode> replacementNodes, ObjList<? extends BoundExpression> replacementColumns) {
            this.replacementNodes = replacementNodes;
            this.replacementColumns = replacementColumns;
            final int count = replacementNodes == null ? 0 : replacementNodes.size();
            if (count > MAX_SCANNED_REPLACEMENTS) {
                replacementIndexes = new ObjIntHashMap<>(count, 0.5, -1);
                for (int i = 0; i < count; i++) {
                    replacementIndexes.putIfAbsent(replacementNodes.getQuick(i), i);
                }
            }
        }
    }
}
