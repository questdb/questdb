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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.CallBinder;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.PostOrderTreeTraversalAlgo;
import io.questdb.griffin.PreparedFunctions;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.StaticTypeFunction;
import io.questdb.griffin.SubqueryCompiler;
import io.questdb.griffin.SubsampleValidator;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.TypeConstant;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.ScalarSubQueryTimestampFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.bool.BooleanSubQueryFunction;
import io.questdb.griffin.engine.functions.cast.CastIntToDateFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDateFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastNullTypeFunctionFactory;
import io.questdb.griffin.engine.functions.columns.BindableColumn;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.IntervalTextConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Binds SQL expressions: walks each expression in post-order, resolves and builds every call through the
 * {@link FunctionResolver}, produces {@link BoundExpression} descriptions and hands each built root to
 * {@link PreparedFunctions}.
 */
public final class FunctionBinder implements CallBinder, FunctionResolver.TimestampTextError, PostOrderTreeTraversalAlgo.Visitor, Mutable {
    /**
     * The instant each constant a canonicalization compares with a TIMESTAMP or DATE operand reads as, by the index of
     * its argument, see {@link #readTemporalConstant}: the canonicalization replaces the constant by a value it reads
     * there, see {@link #replaceTemporalConstant}.
     */
    private final ObjList<ComparedInstant> argumentInstants = new ObjList<>();
    private final IntList argumentLeafMarks = new IntList();
    private final IntList argumentPositions = new IntList();
    private final IntList argumentTypes = new IntList();
    private final ObjList<BoundExpression> arguments = new ObjList<>();
    private final ObjList<BoundExpression> callArguments = new ObjList<>();
    private final ObjList<Function> callFunctions = new ObjList<>();
    private final IntList callPositions;
    /**
     * The stand-ins of the call the binder creates: a call creates its arguments before it canonicalizes its
     * comparison, so each canonicalization reuses all of them.
     */
    private final ObjList<CanonicalTimestampConstant> canonicalTimestamps = new ObjList<>();
    // the text a PIVOT IN value, or a SYMBOL constant compared with a TIMESTAMP, spells, see bindComparedValue() and
    // validateTimestampText()
    private final ComparedInstant comparedInstant = new ComparedInstant();
    private final MonotonicTimestampFunctionFactory.ConstantArguments constantArguments = new MonotonicTimestampFunctionFactory.ConstantArguments();
    private final BindContext ctx;
    private final Decimal128 decimal128 = new Decimal128();
    private final Decimal256 decimal256 = new Decimal256();
    // the arguments of the call over two distinct values, see distinctValueComparison()
    private final IntList distinctPositions = new IntList(2);
    private final ObjList<Function> distinctValues = new ObjList<>(2);
    // the indexes of the members a canonicalization drops, see canonicalizeTemporalMembers()
    private final IntList droppedMembers = new IntList();
    // the intervals of a text member a canonicalization reads, see canonicalizeTemporalMembers()
    private final LongList memberIntervals = new LongList();
    private final StringSink memberSink = new StringSink();
    private final IntList expressionLeafMarks = new IntList();
    private final ObjList<BoundExpression> expressionStack = new ObjList<>();
    /**
     * The column references of the expressions folds drop, each as {@code columnId << 32 | position}: the query
     * references the columns although its plan no longer reads them, see {@link #getFoldedReferences}.
     */
    private final LongList foldedReferences = new LongList();
    private final ExpressionVisitor foldedReferenceRecorder = expression -> {
        final int columnId = ReferencedColumns.referencedColumnId(expression);
        if (columnId > -1) {
            foldedReferences.add(foldedReference(columnId, expression.getPosition()));
        }
        return TreeWalk.CONTINUE;
    };
    // the frame of each root binding now, innermost last, and frames the binder reuses beyond them
    private final ObjList<ExpressionFrame> frames = new ObjList<>();
    private final ObjList<Function> functionStack = new ObjList<>();
    private final IntList positionStack = new IntList();
    private final FunctionResolver.Resolution resolution = new FunctionResolver.Resolution();
    private final FunctionResolver resolver;
    private final SubqueryCompiler subqueryCompiler;
    private final PostOrderTreeTraversalAlgo traverseAlgo;
    private final ObjList<BoundExpression> unconstructed = new ObjList<>();
    private final ObjObjHashMap<BoundExpression, BoundExpression> unconstructedIndex = new ObjObjHashMap<>();
    private int canonicalTimestampCount;
    // the frame of the root binding now, null between bindings
    private ExpressionFrame frame;
    private int frameCount;
    private boolean isCallResolving;
    private boolean isPolicyBinding;

    /**
     * Allocates descriptions from the context's pools and hands built roots to its prepared functions.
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
        this.callPositions = temporaries.newIntList();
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
     * {@code operandType} reads it under {@code reading}, by the rule of {@link ComparedInstant#ofText}: constant text
     * once, here, as the constant of the operand's type the comparison reads, and other text as its conversion, see
     * {@link TemporalTextFunctionFactory}. The binder reads the text arguments of a comparison this way, and a caller
     * that compares values with an operand by a plan of its own, as PIVOT does, reads its values through it.
     *
     * @return the value read, or null for constant text an {@link TemporalReading#EXACT} reading finds equal to no value
     * of the operand's type
     * @throws SqlException the error of {@code =} for constant text that spells no instant the operand holds
     */
    public @Nullable BoundExpression bindComparedValue(BoundExpression value, int operandType, TemporalReading reading) throws SqlException {
        final int type = value.getDataType();
        assert isCaseText(type) : "text expected";
        final int position = value.getPosition();
        if (!(value instanceof ConstantExpression constant)) {
            // PIVOT, the one caller, has no place in an EXPIRE ROWS policy
            assert !isPolicyBinding : "a PIVOT bound as a part of an EXPIRE ROWS policy";
            return ctx.planNodes.functions.next().ofConversion(TemporalTextFunctionFactory.of(type, operandType, reading),
                    value, ctx.planNodes.types.next().of(operandType, position), position);
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        final CharSequence text = constant.getText();
        try {
            comparedInstant.ofText(driver, text);
        } catch (NumericException e) {
            throw timestampTextError("=", value, operandType == ColumnType.DATE, text, position);
        }
        final long ceil;
        final long floor;
        try {
            ceil = comparedInstant.getCeil(driver);
            floor = comparedInstant.getFloor(driver);
        } catch (ImplicitCastException e) {
            throw SqlException.$(position, e.getFlyweightMessage());
        }
        final long instant = switch (reading) {
            case CEIL -> ceil;
            case EXACT -> ceil == floor ? floor : Numbers.LONG_NULL;
            default -> floor;
        };
        if (instant == Numbers.LONG_NULL && text != null) {
            return null;
        }
        return constant(operandType == ColumnType.DATE ? DateConstant.newInstance(instant) : TimestampConstant.newInstance(instant, operandType), position)
                .markLiteral();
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
     * The preferred type applies to an untyped conjunct parameter, before AND binding.
     */
    public BoundExpression bindPredicate(
            ExpressionNode node,
            OutputSchema input,
            CharSequence inputAlias,
            IntHashSet nativeTimestampIds,
            int preferredRootType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return bind(node, BindingRole.PREDICATE, input, inputAlias, preferredRootType, null, null, nativeTimestampIds, executionContext);
    }

    /**
     * Binds a cursor call that a FROM clause or a SELECT list reads rows from, see {@link BindingRole#TABLE_FUNCTION}:
     * its arguments bind, fold and convert as those of any other call, except a sub-query, which compiles, see
     * {@link #createCompiledCursorFunction}, and the prepared functions own the root, which code generation adopts or
     * builds again through the {@link FunctionInstantiator}. A call of a SELECT list passes the columns of the input of
     * the SELECT as {@code selectInput}, see {@link #bindStandaloneName}; a call of a FROM clause passes null.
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
     * Binds under the caller's configured WindowContext, which may carry partition key
     * types without a usable partition record or sink: the prepared window only types
     * and validates the call and is never adopted. The caller clears the context.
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
        assert frameCount == 0 : "a root is binding";
        expressionStack.clear();
        expressionLeafMarks.clear();
        functionStack.clear();
        positionStack.clear();
        arguments.clear();
        argumentLeafMarks.clear();
        argumentPositions.clear();
        argumentTypes.clear();
        callArguments.clear();
        callFunctions.clear();
        callPositions.clear();
        foldedReferences.clear();
        resolution.clear();
        clearUnconstructed(0);
        isPolicyBinding = false;
    }

    @TestOnly
    public void clearExpressions() {
        try {
            ctx.preparedFunctions.clear();
        } finally {
            try {
                ctx.functionInstantiator.clear();
            } finally {
                clear();
                ctx.expressionRewriter.clear();
            }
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
        final ObjList<ExpressionNode> replacementNodes = frame.replacementNodes;
        if (replacementNodes != null) {
            for (int i = 0, n = replacementNodes.size(); i < n; i++) {
                if (replacementNodes.getQuick(i) == node) {
                    pushFunction(pushReplacement(frame.replacementColumns.getQuick(i), node.position), node.position);
                    return false;
                }
            }
        }
        validateNode(node);
        return true;
    }

    @Override
    public ObjList<BoundExpression> getCallArguments() {
        return callArguments;
    }

    @TestOnly
    public BoundExpressionRewriter getExpressionRewriter() {
        return ctx.expressionRewriter;
    }

    @TestOnly
    public FunctionInstantiator getFunctionInstantiator() {
        return ctx.functionInstantiator;
    }

    public boolean isGroupBy(CharSequence name) {
        return resolver.getFunctionFactoryCache().isGroupBy(name);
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
        final boolean isBetween = SqlKeywords.isBetweenKeyword(operator);
        final boolean isDate = (isBetween || FunctionResolver.isTemporalComparisonOperator(operator))
                && arguments.getQuick(isBetween ? 0 : 1 - index).getDataType() == ColumnType.DATE;
        return timestampTextError(operator, arguments.getQuick(index), isDate, text, position);
    }

    @Override
    public void visit(ExpressionNode node) throws SqlException {
        final int count = node.paramCount;
        final Function function;
        if (count == 0) {
            function = switch (node.type) {
                case ExpressionNode.LITERAL -> {
                    if (isStandaloneRole()) {
                        yield bindStandaloneName(node);
                    }
                    final int index = findColumn(node, frame.input, frame.inputAlias);
                    yield index == -1 && isNoArgCall(node) ? resolveCall(node, 0) : createColumn(node, index);
                }
                case ExpressionNode.BIND_VARIABLE -> createParameter(node);
                case ExpressionNode.MEMBER_ACCESS -> captureConstant(new StrConstant(node.token), node.position, null);
                case ExpressionNode.CONSTANT ->
                        captureConstant(resolver.createConstant(node.position, node.token, frame.executionContext), node.position, node.token);
                case ExpressionNode.QUERY -> createCursorFunction(node, frame.executionContext);
                default -> resolveCall(node, 0);
            };
        } else {
            function = resolveCall(node, count);
        }
        pushFunction(function, node.position);
        if (node.type == ExpressionNode.LITERAL) {
            bindProjectedOffsets(node);
        }
    }

    /**
     * The intervals the text at {@code index} carries from the binding of the call a rewrite binds again, see
     * {@link IntervalTextConstant}, or null for text the binder has not read.
     */
    private static @Nullable IntervalSearch boundIntervalSearch(ObjList<Function> args, int index) {
        return args.getQuick(index) instanceof IntervalTextConstant text ? text.getIntervalSearch() : null;
    }

    private static long foldedReference(int columnId, int position) {
        return (long) columnId << 32 | (position & 0xFFFF_FFFFL);
    }

    private static int getColumnIndexQuiet(OutputSchema input, CharSequence qualifier, CharSequence name, int lo, int hi) {
        final int index = input.getColumnIndexQuiet(qualifier, name, lo, hi);
        return index != -1 || !SqlUtil.isQuoteProtectedAlias(name, lo, hi)
                ? index : input.getColumnIndexQuiet(qualifier, name, lo + 1, hi - 1);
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

    private static boolean isCaseText(int type) {
        return type == ColumnType.STRING || type == ColumnType.VARCHAR || type == ColumnType.SYMBOL;
    }

    /**
     * STRING, VARCHAR or SYMBOL text that is constant, NULL text included.
     */
    private static boolean isConstantText(Function function) {
        return function.isConstant() && isCaseText(function.getType());
    }

    private static boolean isConnective(CharSequence name) {
        return SqlKeywords.isAndKeyword(name) || SqlKeywords.isOrKeyword(name);
    }

    /**
     * A call that searches the intervals of its only text, see {@link FunctionFactory#isIntervalSearch()}: a key of
     * TIMESTAMP, TIMESTAMP_NS or DATE type, a constant one included, and a constant STRING or VARCHAR text, see
     * {@link IntervalSearch#isSingleIntervalText}.
     */
    private static boolean isIntervalSearch(FunctionFactoryDescriptor overload, ObjList<Function> args) {
        return overload.getFactory().isIntervalSearch() && args.size() == 2 && FunctionResolver.isTemporal(args.getQuick(0).getType())
                && args.getQuick(1).isConstant() && IntervalSearch.isSingleIntervalText(2, args.getQuick(1).getType());
    }

    private static boolean isLiteral(BoundExpression expression) {
        if (expression instanceof FunctionExpression call) {
            return isNegatedLiteral(call.getName(), call.getArguments());
        }
        return expression instanceof ConstantExpression constant && constant.isLiteral();
    }

    private static boolean isNegatedLiteral(CharSequence name, ObjList<BoundExpression> arguments) {
        return arguments.size() == 1 && Chars.equals(name, "-") && isLiteral(arguments.getQuick(0));
    }

    private static boolean isPrimitiveNumeric(int type) {
        return type == ColumnType.BYTE || type == ColumnType.SHORT || type == ColumnType.INT
                || type == ColumnType.LONG || type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
    }

    /**
     * A TIMESTAMP or DATE value that is not a constant: the side of a comparison whose precision the
     * constants on the other side adopt.
     */
    private static boolean isTemporalOperand(Function function) {
        return !function.isConstant() && FunctionResolver.isTemporal(function.getType());
    }

    /**
     * A TIMESTAMP or DATE constant: a comparison constant the binder brings to the precision of the operand it is
     * compared with.
     */
    private static boolean isTemporalConstant(Function function) {
        return function.isConstant() && FunctionResolver.isTemporal(function.getType());
    }

    private static boolean isTimestampConvertible(OutputSchema output, int timestampType) {
        if (output.getColumnCount() != 1) {
            return false;
        }
        final int columnType = output.getColumnType(0);
        return ColumnType.isNull(columnType) || ColumnType.isConvertibleFrom(columnType, timestampType);
    }

    /**
     * The text of a STRING, VARCHAR or SYMBOL constant, a literal or the text a fold made; null for NULL text or any
     * other expression.
     */
    private static CharSequence literalText(BoundExpression expression) {
        return expression instanceof ConstantExpression constant ? constant.getText() : null;
    }

    /**
     * The error of text a comparison compares with a TIMESTAMP or DATE that spells no instant, see
     * {@link #timestampTextError(CharSequence, int, CharSequence, int)}.
     */
    private static SqlException timestampTextError(CharSequence operator, BoundExpression argument, boolean isDate, CharSequence text, int position) {
        final boolean isBetween = SqlKeywords.isBetweenKeyword(operator);
        if (!isBetween && !FunctionResolver.isTemporalComparisonOperator(operator) || isDate) {
            return SqlException.invalidDate(text, position);
        }
        final boolean isLiteral = argument instanceof ConstantExpression constant && constant.isStringLiteral();
        if (isBetween) {
            return isLiteral ? SqlException.invalidDate(position) : SqlException.invalidDate(text, position);
        }
        if (Chars.equals(operator, '=') || FunctionResolver.isNotEqualsOperator(operator)) {
            if (Chars.indexOf(text, ';') >= 0) {
                return SqlException.$(position, isLiteral ? "not a timestamp, use IN keyword with intervals" : "Not a date, use IN keyword with intervals");
            }
            return isLiteral ? SqlException.$(position, "invalid timestamp") : SqlException.invalidDate(text, position);
        }
        return isLiteral ? SqlException.position(position).put("Invalid date [str='").put(text).put("']") : SqlException.invalidDate(text, position);
    }

    /**
     * Marks the constant a fold made of {@code source}: it keeps the administrative fact of the first call the fold
     * evaluated, and a literal stays a literal over the operator call it folds, see
     * {@link ConstantExpression#getSource()}.
     */
    private static ConstantExpression markSource(ConstantExpression folded, BoundExpression source) {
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

    private static boolean requiresConditionalRebuild(FunctionFactoryDescriptor overload, ObjList<Function> args) {
        final boolean isSwitch = overload.isSwitch();
        if (args == null || !isSwitch && !overload.isCase()) {
            return false;
        }
        final int count = args.size();
        final boolean hasElse = (count & 1) == (isSwitch ? 0 : 1);
        final int firstValue = isSwitch ? 2 : 1;
        int valueType = ColumnType.UNDEFINED;
        boolean hasText = false;
        boolean hasNonConstantChar = false;
        for (int i = firstValue; i < count; i++) {
            if (((i - firstValue) & 1) != 0 && !(hasElse && i == count - 1)) {
                continue;
            }
            final int type = args.getQuick(i).getType();
            if (type == ColumnType.NULL) {
                continue;
            }
            hasText |= isCaseText(type);
            hasNonConstantChar |= type == ColumnType.CHAR && !args.getQuick(i).isConstant();
            // CaseCommon wraps branches outside argsToPoke; only final-layout construction owns them.
            if (hasText && hasNonConstantChar) {
                return true;
            }
            if (valueType != ColumnType.UNDEFINED && valueType != type
                    && !(isPrimitiveNumeric(valueType) && isPrimitiveNumeric(type))
                    && !((isCaseText(valueType) || valueType == ColumnType.CHAR)
                    && (isCaseText(type) || type == ColumnType.CHAR))) {
                return true;
            }
            valueType = type;
        }
        return false;
    }

    /**
     * Returns the operand of a unary NOT, otherwise the node itself.
     */
    private static ExpressionNode unwrapNot(ExpressionNode node) {
        return node.paramCount == 1 && SqlKeywords.isNotKeyword(node.token) ? node.rhs : node;
    }

    private static int windowContextFlags(WindowContext context) {
        return (context.isDesignatedTimestampRead() ? BoundExpression.DESIGNATED_TIMESTAMP : 0)
                | (context.isTimestampOrderRead() ? BoundExpression.ORDERED_INPUT : 0);
    }

    private void addUnconstructed(BoundExpression expression) {
        if (unconstructedIndex.putIfAbsent(expression, expression)) {
            unconstructed.add(expression);
        }
    }

    /**
     * The instant the comparison constant at {@code index} reads as, see {@link #argumentInstants}.
     */
    private ComparedInstant argumentInstant(int index) {
        while (argumentInstants.size() <= index) {
            argumentInstants.add(new ComparedInstant());
        }
        return argumentInstants.getQuick(index);
    }

    /**
     * Records the intervals of the text at {@code index} of an interval IN, or of an IN list element that spells
     * intervals, on its bound text, for the JIT and interval extraction, and hands them to the factory through the
     * text's constant, which the generator adopts or builds again from the bound text.
     */
    private void attachIntervalSearch(ObjList<Function> args, int index, IntervalSearch search) {
        final Function text = args.getQuick(index);
        final ConstantExpression bound = (ConstantExpression) arguments.getQuick(index);
        final ConstantExpression searched = ctx.planNodes.constants.next().of(bound, bound.getSource()).withIntervalSearch(search);
        arguments.setQuick(index, searched);
        args.setQuick(index, FunctionInstantiator.constantFunction(searched));
        Misc.free(text);
    }

    private void beginArguments(int count) {
        arguments.clear();
        argumentLeafMarks.clear();
        for (int i = 0; i < count; i++) {
            final int index = expressionStack.size() - 1;
            arguments.add(expressionStack.getQuick(index));
            argumentLeafMarks.add(expressionLeafMarks.getQuick(index));
            expressionStack.remove(index);
            expressionLeafMarks.removeIndex(index);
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
        frame.replacementNodes = replacementNodes;
        frame.replacementColumns = replacementColumns;
        frame.nativeTimestampIds = nativeTimestampIds;
        try {
            return bindRoot(node, null, 0, null, 0, 0, preferredType);
        } finally {
            exitFrame();
        }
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
     * Pushes the bound arguments {@code args} holds from {@code lo} up to {@code hi} as the operands of the named call,
     * last argument first as a post-order walk visits them, then resolves the call over them.
     */
    private void bindCallArguments(CharSequence name, int position, ObjList<? extends BoundExpression> args, int lo, int hi) throws SqlException {
        for (int i = hi - 1; i >= lo; i--) {
            pushArgument(args.getQuick(i));
        }
        pushFunction(resolveCall(name, position, isGroupBy(name) ? CallRole.AGGREGATE_ROOT : CallRole.ROOT, false, hi - lo), position);
    }

    /**
     * Reads the timestamp column the literal names through the dateadd calls of the and_offset predicates around it,
     * innermost first, see {@link ExpressionFrame#projectedOffsetColumns}.
     */
    private void bindProjectedOffsets(ExpressionNode node) throws SqlException {
        final ObjList<ExpressionNode> columns = frame.projectedOffsetColumns;
        final int position = node.position;
        for (int i = columns.size() - 1; i > -1; i--) {
            if (columns.getQuick(i) == node) {
                pushFunction(captureConstant(IntConstant.newInstance(frame.projectedOffsetStrides.getQuick(i)), position, null), position);
                final CharSequence unit = frame.projectedOffsetUnits.getQuick(i);
                pushFunction(captureConstant(resolver.createConstant(position, unit, frame.executionContext), position, unit), position);
                pushFunction(resolveCall("dateadd", position, CallRole.PROJECTED_OFFSET, false, 3), position);
            }
        }
    }

    /**
     * Binds the root of the current frame, the expression tree of the node or, without a node, the named call over the
     * already-bound arguments {@code args} holds from {@code lo} up to {@code hi}, and hands its built root to the
     * prepared functions.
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
        final OutputSchema input = frame.input;
        final SqlExecutionContext executionContext = frame.executionContext;
        final int preparationMark = ctx.preparedFunctions.mark();
        final PreparedFunctions.Entry entry = ctx.preparedFunctions.begin();
        frame.preparation = entry;
        final int expressionMark = expressionStack.size();
        final int functionMark = functionStack.size();
        final int unconstructedMark = unconstructed.size();
        final int syntheticNodeMark = ctx.syntheticNodes.getPos();
        final int staticTypeMark = ctx.planNodes.staticTypes.getPos();
        final boolean isUpdateAssignment = frame.role == BindingRole.UPDATE_ASSIGNMENT;
        try {
            if (node == null) {
                bindCallArguments(callName, callPosition, args, lo, hi);
            } else {
                bindTree(node, executionContext);
            }
            final int rootPosition = positionStack.getLast();
            Function function = foldRoot(popFunction(), rootPosition);
            assert functionStack.size() == functionMark;
            if (function instanceof StaticTypeFunction) {
                // UPDATE converts the owned root while binding; every other root is built by its generator.
                if (isUpdateAssignment) {
                    function = ctx.functionInstantiator.realize(expressionStack.getQuick(expressionMark), input, entry, executionContext);
                    ctx.preparedFunctions.own(entry, function);
                }
            } else {
                ctx.preparedFunctions.own(entry, function);
            }
            if (preferredType != ColumnType.UNDEFINED
                    && (isUpdateAssignment ? ColumnType.isUndefined(function.getType()) : function.isUndefined())) {
                function.assignType(preferredType, executionContext.getBindVariableService());
                finish(function);
            }
            assert expressionStack.size() == expressionMark + 1;
            ctx.preparedFunctions.describe(entry, expressionStack.getQuick(expressionMark));
            assert PreparedFunctions.hasOnlyReadLeaves(entry) : "bound leaf is not read by its description";
            return entry.getExpression();
        } catch (Throwable th) {
            // Release partially bound operands best-effort; only completed roots enter this scope.
            for (int i = functionStack.size() - 1; i >= functionMark; i--) {
                Misc.free(functionStack.getQuick(i), th);
            }
            ctx.preparedFunctions.closeSince(preparationMark, th);
            throw th;
        } finally {
            functionStack.setPos(functionMark);
            positionStack.setPos(functionMark);
            ctx.syntheticNodes.rewind(syntheticNodeMark);
            arguments.clear();
            argumentLeafMarks.clear();
            argumentPositions.clear();
            expressionStack.setPos(expressionMark);
            expressionLeafMarks.setPos(expressionMark);
            clearUnconstructed(unconstructedMark);
            ctx.planNodes.staticTypes.rewind(staticTypeMark);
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
    private Function bindStandaloneName(ExpressionNode node) throws SqlException {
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
        foldedReferences.add(foldedReference(input.getColumnId(columnIndex), node.position));
        return captureTypedNull(input.getColumnType(columnIndex), node.position);
    }

    /**
     * Binds the sub-query of an expression. One nested in a view's PIVOT IN subquery runs only the calls, table
     * functions and SHOW statements its generated plan keeps, as one in a column that nothing reads keeps none, so
     * binding admits those that need the Enterprise security context of the caller, here and at every depth below,
     * rather than rejecting them. Each records the fact on what code generation consumes, see {@link #describeCall}
     * and {@link io.questdb.griffin.TableFunctionSources}, and code generation, which generates the subquery with the
     * context flagged again, rejects exactly those it adopts, builds or takes, see
     * {@link SqlExecutionRequirements#checkViewMetadataSubquery}.
     */
    private Subquery bindSubquery(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        if (!executionContext.isViewMetadataSubquery()) {
            return subqueryCompiler.bindSubquery(node.queryModel, node.position, executionContext);
        }
        executionContext.setViewMetadataSubquery(false);
        try {
            return subqueryCompiler.bindSubquery(node.queryModel, node.position, executionContext);
        } finally {
            executionContext.setViewMetadataSubquery(true);
        }
    }

    /**
     * Timestamp interval analysis binds a sub-query BETWEEN bound pair low bound first.
     */
    private void bindTimestampBetweenLowerBound(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode lo = findTimestampBetweenLowerBound(node);
        if (lo != null) {
            frame.boundLowerBound = bindSubquery(lo, executionContext);
            frame.boundLowerBoundNode = lo;
        }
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
                rewriteAndOffsets(node);
            }
            bindTimestampBetweenLowerBound(node, executionContext);
        }
        if (isRewritable) {
            // Caller-selected group keys refer to exact subtrees. Reassociating
            // their ancestors here could move children across that boundary.
            node.reassociateConstants(resolver.getConfiguration().getCairoSqlLegacyOperatorPrecedence());
        }
        traverseAlgo.traverse(node, this);
    }

    /**
     * The leaf mark of the call whose arguments are being bound: its leaves follow it in the preparation.
     */
    private int callLeafMark() {
        final int count = argumentLeafMarks.size();
        return count > 0 ? argumentLeafMarks.getQuick(count - 1) : leafMark();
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

    /**
     * A stand-in for the TIMESTAMP constant {@code value} at {@code timestampType}, which is not NULL.
     */
    private CanonicalTimestampConstant canonicalTimestamp(long value, int timestampType) {
        if (canonicalTimestampCount == canonicalTimestamps.size()) {
            canonicalTimestamps.add(new CanonicalTimestampConstant());
        }
        return canonicalTimestamps.getQuick(canonicalTimestampCount++).of(value, timestampType);
    }

    /**
     * Rounds the two symmetric bounds of the operand inward to its precision when both are constants, each where the call
     * spells it, toward the other, so a bound the operand holds keeps its value and the text that spells it, folding the
     * call to false when no value lies between them, see {@link TemporalReading#SYMMETRIC}; a single constant bound
     * reaches the operand's precision only when it is exact there, so the call compares it with the other, runtime,
     * bound at its finer precision, at which a text bound then reads. A NULL text bound reads as the NULL of the
     * operand's type.
     */
    private Function canonicalizeTemporalBounds(CharSequence operator, ObjList<Function> args, int operandIndex, int loIndex, int hiIndex)
            throws SqlException {
        final Function operand = args.getQuick(operandIndex);
        final int operandType = operand.getType();
        final boolean isLoText = isConstantText(args.getQuick(loIndex));
        final boolean isHiText = isConstantText(args.getQuick(hiIndex));
        final boolean isLoConstant = isLoText || !operand.isConstant() && isTemporalConstant(args.getQuick(loIndex));
        final boolean isHiConstant = isHiText || !operand.isConstant() && isTemporalConstant(args.getQuick(hiIndex));
        if (!isLoConstant && !isHiConstant) {
            return null;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        long loValue = Numbers.LONG_NULL;
        int loType = operandType;
        if (isLoConstant) {
            final ComparedInstant lo = readComparedConstant(operator, args, loIndex, driver);
            loValue = lo.getValue();
            loType = lo.getType();
        }
        long hiValue = Numbers.LONG_NULL;
        int hiType = operandType;
        if (isHiConstant) {
            final ComparedInstant hi = readComparedConstant(operator, args, hiIndex, driver);
            hiValue = hi.getValue();
            hiType = hi.getType();
        }
        if (isLoConstant && isHiConstant) {
            if (!isLoText && !isHiText && isOperandTyped(args, loIndex, operandType) && isOperandTyped(args, hiIndex, operandType)) {
                return null;
            }
            if (loValue == Numbers.LONG_NULL || hiValue == Numbers.LONG_NULL) {
                replaceTextConstant(args, loIndex, isLoText, loValue, loType, operandType);
                replaceTextConstant(args, hiIndex, isHiText, hiValue, hiType, operandType);
                return null;
            }
            final long low = driver.betweenLo(loValue, loType, hiValue, hiType);
            final long high = driver.betweenHi(loValue, loType, hiValue, hiType);
            if (low > high) {
                return BooleanConstant.FALSE;
            }
            final boolean isLoLower = driver.ceilFrom(loValue, loType) == low;
            replaceTemporalConstant(args, loIndex, isLoLower ? low : high, operandType);
            replaceTemporalConstant(args, hiIndex, isLoLower ? high : low, operandType);
            return null;
        }
        final int index = isLoConstant ? loIndex : hiIndex;
        final boolean isText = isLoConstant ? isLoText : isHiText;
        final long value = isLoConstant ? loValue : hiValue;
        final int type = isLoConstant ? loType : hiType;
        if (!isText && isOperandTyped(args, index, operandType)) {
            return null;
        }
        if (value != Numbers.LONG_NULL && driver.isExactFrom(value, type)) {
            replaceTemporalConstant(args, index, driver.ceilFrom(value, type), operandType);
        } else {
            replaceTextConstant(args, index, isText, value, type, operandType);
        }
        return null;
    }

    /**
     * Rewrites a comparison of a TIMESTAMP or DATE operand with constants of another precision into the
     * same comparison at the operand's precision, so every consumer compares column-precision values. Each
     * constant the call compares with an operand reads as the call declares, see
     * {@link FunctionFactory#getTemporalReading}: a {@link TemporalReading#FLOOR} constant rounds down and a
     * {@link TemporalReading#CEIL} one up, an {@link TemporalReading#EXACT} constant the operand cannot hold makes the
     * call what it is over two distinct values, false for {@code =} and true for {@code !=}, and two
     * {@link TemporalReading#SYMMETRIC} bounds round inward together, see {@link #canonicalizeTemporalBounds}. A member
     * of a membership test that the operand cannot hold drops out, see {@link #canonicalizeTemporalMembers}. Constant
     * text reads by the rule every comparison reads text by, see {@link ComparedInstant#ofText}, once, here, whether the
     * operand is constant or not, and NULL text reads as the NULL of the operand's type, so no conversion of constant
     * text reaches the call. Text that spells no instant, and a constant outside the range of the operand's precision,
     * fail at their position, see {@link #readComparedConstant}.
     * Returns the boolean the comparison folds to, or null.
     */
    private Function canonicalizeTemporalComparison(FunctionFactoryDescriptor overload, CharSequence operator, ObjList<Function> args,
                                                    IntList positions, int position) throws SqlException {
        canonicalTimestampCount = 0;
        final int count = args == null ? 0 : args.size();
        final FunctionFactory factory = overload.getFactory();
        if (factory.isMembershipTest()) {
            return count < 2 || factory.isIntervalSearch() && IntervalSearch.isSingleIntervalText(count, args.getQuick(1).getType())
                    ? null : canonicalizeTemporalMembers(factory, args, positions);
        }
        int bound = -1;
        for (int i = 0; i < count; i++) {
            final int operandIndex = factory.getComparedTimestampIndex(i);
            if (operandIndex < 0 || !FunctionResolver.isTemporal(args.getQuick(operandIndex).getType())) {
                continue;
            }
            final TemporalReading reading = factory.getTemporalReading(i);
            final Function folded;
            if (reading != TemporalReading.SYMMETRIC) {
                folded = canonicalizeTemporalConstant(overload, operator, args, operandIndex, i, reading, position);
            } else if (bound < 0) {
                bound = i;
                continue;
            } else {
                folded = canonicalizeTemporalBounds(operator, args, operandIndex, bound, i);
            }
            if (folded != null) {
                return folded;
            }
        }
        return null;
    }

    /**
     * Brings the constant at {@code index}, which the call compares with the operand at {@code operandIndex}, to the
     * operand's precision as {@code reading} says, see {@link #canonicalizeTemporalComparison}: constant text compared
     * with any TIMESTAMP or DATE operand, and a TIMESTAMP or DATE constant of another type compared with one that is not
     * constant.
     */
    private Function canonicalizeTemporalConstant(FunctionFactoryDescriptor overload, CharSequence operator, ObjList<Function> args,
                                                  int operandIndex, int index, TemporalReading reading, int position) throws SqlException {
        final Function operand = args.getQuick(operandIndex);
        final int operandType = operand.getType();
        final boolean isText = isConstantText(args.getQuick(index));
        if (!isText && (operand.isConstant() || !isTemporalConstant(args.getQuick(index)) || isOperandTyped(args, index, operandType))) {
            return null;
        }
        final TimestampDriver driver = ComparedInstant.getDriver(operandType);
        final ComparedInstant constant = readComparedConstant(operator, args, index, driver);
        if (constant.getValue() == Numbers.LONG_NULL) {
            replaceTextConstant(args, index, isText, Numbers.LONG_NULL, operandType, operandType);
            return null;
        }
        final long ceil = constant.getCeil(driver);
        final long floor = constant.getFloor(driver);
        final boolean isExact = ceil == floor;
        switch (reading) {
            case CEIL -> replaceTemporalConstant(args, index, ceil, operandType);
            case FLOOR -> replaceTemporalConstant(args, index, floor, operandType);
            default -> {
                assert reading == TemporalReading.EXACT : "a symmetric bound reads with its pair";
                if (!isExact) {
                    return distinctValueComparison(overload, operandIndex, operandType, position);
                }
                replaceTemporalConstant(args, index, ceil, operandType);
            }
        }
        return null;
    }

    /**
     * Brings each member of a membership test that the test compares with a TIMESTAMP or DATE key, see
     * {@link FunctionFactory#isMembershipTest}, to the key's precision, in one pass from the first member to the last,
     * so the first member that fails reports its error. A key of any type that holds instants qualifies, a constant
     * one included. A member reads as an instant: a TIMESTAMP or DATE constant, see {@link #readTemporalConstant}, an
     * integral constant over a DATE key, which spells milliseconds as {@code =} reads it, or constant text, which an
     * interval search reads by {@link IntervalSearch#parseElement}, the one rule a list element and the same text bound
     * at runtime read by, and which attaches the intervals of text that spells no instant to the text, see
     * {@link #attachIntervalSearch}. An instant the key holds becomes the key's value, NULL included; one it cannot
     * hold matches no row and drops out of the test, unless the test would be left with a single STRING or VARCHAR
     * member, which an interval search would read as intervals, see {@link IntervalSearch#isSingleIntervalText}. A
     * runtime integral member over a DATE key reads as a DATE, see {@link #convertIntegralToDate}. Returns false when
     * no member can match, otherwise null.
     */
    private Function canonicalizeTemporalMembers(FunctionFactory factory, ObjList<Function> args, IntList positions) throws SqlException {
        droppedMembers.clear();
        boolean isMatchable = false;
        for (int i = 1, n = args.size(); i < n; i++) {
            final int keyIndex = factory.getComparedTimestampIndex(i);
            final int keyType = keyIndex < 0 ? ColumnType.UNDEFINED : args.getQuick(keyIndex).getType();
            final Function member = args.getQuick(i);
            final int type = member.getType();
            if (!FunctionResolver.isTemporal(keyType)) {
                isMatchable = true;
                continue;
            }
            assert factory.getTemporalReading(i) == TemporalReading.EXACT : "a member matches only the value it spells";
            if (!member.isConstant()) {
                if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                    convertIntegralToDate(args, i);
                }
                isMatchable = true;
                continue;
            }
            if (isOperandTyped(args, i, keyType)) {
                isMatchable = true;
                continue;
            }
            final TimestampDriver driver = ComparedInstant.getDriver(keyType);
            final ComparedInstant instant;
            if (isCaseText(type)) {
                assert arguments.getQuick(i) instanceof ConstantExpression : "constant text bound to a non-constant";
                assert factory.isIntervalSearch() : "a membership test over a TIMESTAMP or DATE key reads text as an IN list does";
                final ConstantExpression text = (ConstantExpression) arguments.getQuick(i);
                final IntervalSearch bound = boundIntervalSearch(args, i);
                if (bound != null) {
                    // a rewrite moved the member to a key of another type, which reads it as the key it was bound for
                    final IntervalSearch search = bound.atKeyType(keyType);
                    attachIntervalSearch(args, i, search);
                    isMatchable |= search.getIntervals().size() > 0;
                    continue;
                }
                memberIntervals.clear();
                instant = argumentInstant(i);
                if (!IntervalSearch.parseElement(keyType, frame.executionContext.getCairoEngine().getConfiguration(), text.getText(),
                        text.getPosition(), instant, memberIntervals, memberSink)) {
                    attachIntervalSearch(args, i, IntervalSearch.ofElement(keyType, memberIntervals));
                    isMatchable |= memberIntervals.size() > 0;
                    continue;
                }
            } else if (FunctionResolver.isTemporal(type)) {
                validateTemporalConstant(args, i, driver);
                // a TIMESTAMP or DATE constant carries no text, so it reads as its value
                instant = readTemporalConstant(args, i, driver);
            } else if (keyType == ColumnType.DATE && (type == ColumnType.LONG || type == ColumnType.INT)) {
                instant = argumentInstant(i).of(member.getLong(null), ColumnType.DATE);
            } else {
                isMatchable = true;
                continue;
            }
            final long ceil;
            final long floor;
            try {
                ceil = instant.getCeil(driver);
                floor = instant.getFloor(driver);
            } catch (ImplicitCastException e) {
                throw SqlException.$(arguments.getQuick(i).getPosition(), e.getFlyweightMessage());
            }
            if (ceil == floor) {
                replaceTemporalConstant(args, i, ceil, keyType);
                isMatchable = true;
            } else {
                droppedMembers.add(i);
            }
        }
        final int droppedCount = droppedMembers.size();
        int kept = -1;
        if (droppedCount > 0 && args.size() - droppedCount == 2) {
            int remaining = 1;
            while (droppedMembers.contains(remaining)) {
                remaining++;
            }
            if (IntervalSearch.isSingleIntervalText(2, args.getQuick(remaining).getType())) {
                kept = 0;
            }
        }
        for (int k = droppedCount - 1; k > -1; k--) {
            final int i = droppedMembers.getQuick(k);
            if (k == kept) {
                final ComparedInstant instant = argumentInstants.getQuick(i);
                replaceTemporalConstant(args, i, instant.getValue(), instant.getType());
                continue;
            }
            Misc.free(args.getQuick(i));
            args.remove(i);
            arguments.remove(i);
            argumentLeafMarks.removeIndex(i);
            if (positions != null) {
                positions.removeIndex(i);
            }
        }
        return isMatchable ? null : BooleanConstant.FALSE;
    }

    private Function captureConstant(Function function, int position, CharSequence token) {
        try {
            if (function instanceof TypeConstant) {
                push(type(function, position), leafMark());
                return function;
            }
            push(literal(function, position, token), leafMark());
            return function;
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    /**
     * Records in the bound tree the conversion the resolver inserted at the argument index, see
     * {@link FunctionResolver.Resolution#getConversion}: the call of the conversion over the bound argument and the type
     * it converts to, or the constant a constant conversion folds to.
     */
    private Function captureImplicitConversion(int index, Function function, int position, FunctionFactoryDescriptor overload) throws SqlException {
        if (function.isConstant()) {
            final Function folded = resolver.functionToConstant(function, position);
            final RequirementFact administrativeFact = RequirementFact.firstAdministrative(arguments.getQuick(index));
            arguments.setQuick(index, constant(folded, position).withAdministrativeFact(administrativeFact));
            return folded;
        }
        final BoundExpression argument = arguments.getQuick(index);
        final FunctionExpression conversion = MonotonicTimestampFunctionFactory.recordOrderFacts(ctx.planNodes.functions.next()
                .ofConversion(overload, argument, ctx.planNodes.types.next().of(function.getType(), position), position), constantArguments);
        if (isPolicyBinding) {
            conversion.markPolicyPredicate();
        }
        if (!unconstructedIndex.excludes(argument)) {
            addUnconstructed(conversion);
        }
        arguments.setQuick(index, conversion);
        return function;
    }

    private void captureImplicitConversions(ObjList<Function> args, IntList positions) throws SqlException {
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            final FunctionFactoryDescriptor conversion = resolution.getConversion(i);
            if (conversion != null) {
                try {
                    args.setQuick(i, captureImplicitConversion(i, args.getQuick(i), positions.getQuick(i), conversion));
                } catch (Throwable th) {
                    Misc.freeObjList(args, th);
                    throw th;
                }
            }
        }
    }

    private void captureParameter(Function function, ExpressionNode node, boolean isPredefined) {
        try {
            final BindVariableExpression parameter = ctx.planNodes.parameters.next().of(node.token, function.getType(), BoundExpression.functionFlags(function), node.position);
            push(isPredefined ? parameter.markPredefined() : parameter, leafMark());
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    private Function captureTypedNull(int columnType, int position) {
        if (ColumnType.isArray(columnType)) {
            final FunctionFactoryDescriptor castNull = resolver.getFunctionFactoryCache()
                    .getCastOverload(CastNullTypeFunctionFactory.class);
            if (ColumnType.decodeArrayElementType(columnType) == ColumnType.DOUBLE && castNull != null) {
                final Function nullArray = Constants.getNullConstant(columnType);
                try {
                    push(ctx.planNodes.functions.next().ofConversion(
                            castNull,
                            ctx.planNodes.constants.next().ofNull(position),
                            ctx.planNodes.types.next().of(columnType, position),
                            position
                    ), leafMark());
                    return nullArray;
                } catch (Throwable th) {
                    Misc.free(nullArray, th);
                    throw th;
                }
            }
            push(ctx.planNodes.constants.next().ofNull(position), leafMark());
            return NullConstant.NULL;
        }
        final Function nullConstant = Constants.getNullConstant(columnType);
        try {
            push(constant(nullConstant, position), leafMark());
            return nullConstant;
        } catch (Throwable th) {
            Misc.free(nullConstant, th);
            throw th;
        }
    }

    /**
     * Converts the runtime integral member at {@code index} of a membership test over a DATE key to the DATE it spells
     * in milliseconds, as {@code =} reads such a value, and records the conversion in the bound tree, so every consumer
     * reads a DATE, see {@link #canonicalizeTemporalMembers}.
     */
    private void convertIntegralToDate(ObjList<Function> args, int index) throws SqlException {
        final Function member = args.getQuick(index);
        final boolean isInt = member.getType() == ColumnType.INT;
        final Function conversion = isInt ? new CastIntToDateFunctionFactory.CastIntToDateFunction(member)
                : new CastLongToDateFunctionFactory.CastLongToDateFunction(member);
        final FunctionFactoryDescriptor descriptor = resolver.getFunctionFactoryCache()
                .getCastOverload(isInt ? CastIntToDateFunctionFactory.class : CastLongToDateFunctionFactory.class);
        assert descriptor != null : "integral to DATE cast is not registered";
        args.setQuick(index, captureImplicitConversion(index, conversion, arguments.getQuick(index).getPosition(), descriptor));
    }

    private void clearUnconstructed(int mark) {
        while (unconstructed.size() > mark) {
            unconstructedIndex.remove(unconstructed.popLast());
        }
    }

    /**
     * Closes the column leaves at {@code [from, to)} of the preparation: a fold evaluated the operand they belong
     * to, so the bound description no longer reads them.
     */
    private void closeLeaves(int from, int to) {
        if (from < to) {
            final ObjList<BindableColumn> leaves = frame.preparation.leaves;
            for (int i = from; i < to; i++) {
                final BindableColumn leaf = leaves.getQuick(i);
                if (leaf.isOpen()) {
                    leaf.close();
                }
            }
        }
    }

    /**
     * Builds the arguments the binder typed without constructing them, for a parent that is constructed now.
     */
    private void constructArguments(ObjList<Function> args, int count, SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0; i < count; i++) {
            final BoundExpression argument = arguments.getQuick(i);
            if (!unconstructedIndex.excludes(argument)) {
                final Function placeholder = args.getQuick(i);
                args.setQuick(i, ctx.functionInstantiator.realize(argument, frame.input, frame.preparation, executionContext));
                Misc.free(placeholder);
            }
        }
    }

    private Function createColumn(ExpressionNode node, int foundIndex) throws SqlException {
        final OutputSchema input = frame.input;
        if (foundIndex == -1) {
            final Function outer = createOuterColumn(node);
            if (outer != null) {
                return outer;
            }
        }
        final int index = checkColumn(node, foundIndex, input, frame.inputAlias);
        final int type = input.getColumnType(index);
        final int columnId = input.getColumnId(index);
        final int mark = leafMark();
        final Function leaf = frame.preparation.addColumn(frame.role == BindingRole.WINDOW
                ? FunctionInstantiator.createColumnFunction(node.position, index, type, input)
                : FunctionInstantiator.createColumnLeaf(node.position, columnId, index, type, input));
        push(ctx.planNodes.columns.next().of(columnId, type, node.position), mark);
        return leaf;
    }

    /**
     * Compiles a sub-query in the arguments of a table-function call while the call binds, as a PIVOT IN sub-query
     * compiles, and builds the call over the factory of the sub-query: the source of the call describes the factory
     * the call builds, see {@link io.questdb.griffin.TableFunctionSources}, and one that returns the rows of its cursor
     * argument takes the properties of the sub-query's factory. Code generation adopts the root, and with it the
     * factory, where it takes the source first, and generates the sub-query again for every other take, such as that
     * of a copy of the source. The sub-query compiles outside a view's PIVOT IN sub-query, as {@link #bindSubquery}
     * binds one; code generation rejects what it admitted only where it takes the source.
     */
    private Function createCompiledCursorFunction(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        final boolean wasViewMetadataSubquery = executionContext.isViewMetadataSubquery();
        executionContext.setViewMetadataSubquery(false);
        try {
            final CursorExpression cursor = nextCursor().of(subqueryCompiler.compileSubquery(node.queryModel, node.position, executionContext), node.position);
            final Function function = new CursorFunction(ctx.functionInstantiator.generateSubquery(cursor, executionContext));
            push(cursor, leafMark());
            return function;
        } finally {
            executionContext.setViewMetadataSubquery(wasViewMetadataSubquery);
        }
    }

    private Function createCursorFunction(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        if (frame.role == BindingRole.TABLE_FUNCTION) {
            return createCompiledCursorFunction(node, executionContext);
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
        frame.preparation.isRebuildRequired = true;
        final CursorExpression cursor = nextCursor().of(subquery, node.position);
        if ((node.queryModel == scope.timestampFromSubquery || node.queryModel == scope.timestampToSubquery)
                && isTimestampConvertible(subquery.getRoot().getOutput(), scope.timestampSubqueryType)) {
            push(nextCursor().ofTimestamp(cursor, scope.timestampSubqueryType,
                    BoundExpression.RUNTIME_CONSTANT | cursor.getFunctionFlags() & BoundExpression.STABLE_WITHIN_EXECUTION), leafMark());
            return new ScalarSubQueryTimestampFunction(new CursorFunction(subquery.getOutputMetadata()), node.position, scope.timestampSubqueryType);
        }
        push(cursor, leafMark());
        return new CursorFunction(subquery.getOutputMetadata());
    }

    /**
     * Builds the description of a call over coerced arguments and constructs it, or leaves it unconstructed with
     * a static type placeholder when the binder can type it without construction.
     */
    private Function createFunction(
            FunctionFactoryDescriptor overload,
            CharSequence name,
            int position,
            CallRole role,
            boolean isSetOperation,
            ObjList<Function> args,
            IntList positions
    ) throws SqlException {
        final int staticType;
        try {
            validateTimestampText(overload, name, args);
            Function folded = canonicalizeTemporalComparison(overload, name, args, positions, position);
            IntervalSearch intervalSearch = null;
            if (folded == null && isIntervalSearch(overload, args)) {
                assert arguments.getQuick(1) instanceof ConstantExpression : "constant text bound to a non-constant";
                final ConstantExpression text = (ConstantExpression) arguments.getQuick(1);
                final IntervalSearch bound = boundIntervalSearch(args, 1);
                if (bound != null) {
                    // a rewrite moved the text to a key of another type, which reads it as the key it was bound for
                    intervalSearch = bound.atKeyType(args.getQuick(0).getType());
                    if (intervalSearch.getIntervals() != null && intervalSearch.getIntervals().size() == 0) {
                        intervalSearch = null;
                    }
                } else {
                    intervalSearch = IntervalSearch.parse(args.getQuick(0).getType(), frame.executionContext.getCairoEngine().getConfiguration(),
                            args.getQuick(1).getStrA(null), positions.getQuick(1));
                }
                if (intervalSearch == null) {
                    folded = BooleanConstant.FALSE;
                }
            }
            if (folded != null) {
                Misc.freeObjList(args);
                dropLeaves(callLeafMark(), leafMark());
                push(ctx.planNodes.constants.next().ofBoolean(folded.getBool(null), position).markLiteral()
                        .withAdministrativeFact(firstAdministrativeArgument()), leafMark());
                return folded;
            }
            final int count = args == null ? 0 : args.size();
            final int signatureCount = overload.getSigArgCount();
            final boolean variadic = signatureCount > 0
                    && FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(signatureCount - 1)) == ColumnType.VAR_ARG;
            if (variadic ? count < signatureCount - 1 : count != signatureCount) {
                throw new IllegalStateException("selected function arity has changed");
            }
            // Check actual normalized children, not just signature types. Numeric
            // getter promotion does not introduce an implicit cast expression.
            for (int i = 0; i < count; i++) {
                final Function arg = args.getQuick(i);
                final int type = arg.getType();
                arguments.setQuick(i, normalizeArgument(arguments.getQuick(i), arg));
                final int tag = ColumnType.tagOf(type);
                final int signatureFlags = overload.getArgTypeWithFlags(Math.min(i, signatureCount - 1));
                final int signatureType = FunctionFactoryDescriptor.toTypeTag(signatureFlags);
                if (tag == ColumnType.ARRAY && !FunctionFactoryDescriptor.isArray(signatureFlags)
                        && signatureType != ColumnType.VAR_ARG && !overload.isArrayElementWiseScalar()
                        || arguments.getQuick(i).getDataType() != type) {
                    throw new IllegalStateException("bound argument does not match its function");
                }
            }
            if (intervalSearch != null) {
                attachIntervalSearch(args, 1, intervalSearch);
            }
            validateCursorColumns(overload.getFactory(), count);
            if (requiresConditionalRebuild(overload, args)) {
                frame.preparation.isRebuildRequired = true;
            }
            argumentPositions.clear();
            if (positions != null) {
                argumentPositions.addAll(positions);
            }
            // a call whose text converts records the conversion, which only a constructed call does
            final int declaredType = !FunctionResolver.isTemporalTextConverted(overload, args)
                    || isPolicyBinding && resolver.hasPolicyText(overload, args) ? ColumnType.UNDEFINED
                    : staticResultType(overload, role, count);
            staticType = declaredType != ColumnType.UNDEFINED
                    && resolver.admitUnconstructed(overload, position, name, args, positions, frame.executionContext)
                    ? declaredType : ColumnType.UNDEFINED;
            if (staticType == ColumnType.UNDEFINED) {
                constructArguments(args, count, frame.executionContext);
            }
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }
        if (staticType != ColumnType.UNDEFINED) {
            assert args != null : "a call without arguments has no static type";
            prepareUnconstructedArguments(args);
            Misc.freeObjList(args);
            args.clear();
            // The audit contract of RelocatableScalarFactories: a SYMBOL result or argument denies parallelism.
            int flags = BoundExpression.STABLE_WITHIN_EXECUTION | (ColumnType.tagOf(staticType) == ColumnType.SYMBOL ? BoundExpression.NO_PARALLELISM : 0);
            for (int i = 0, n = arguments.size(); i < n; i++) {
                flags |= arguments.getQuick(i).getFunctionFlags() & BoundExpression.NO_PARALLELISM;
            }
            addUnconstructed(pushCall(name, role, isSetOperation, describeCall(overload, name, staticType, flags, position)));
            //noinspection resource
            return ctx.planNodes.staticTypes.next().of(staticType, (flags & BoundExpression.NO_PARALLELISM) == 0);
        }
        materializeCanonicalTimestamps(args);
        if (isPolicyBinding) {
            resolver.convertPolicyText(resolution, overload, args, positions);
        } else {
            resolver.convertTemporalText(resolution, overload, args, positions);
        }
        captureImplicitConversions(args, positions);
        final Function first = args != null && args.size() == 2 ? args.getQuick(0) : null;
        final Function second = first != null ? args.getQuick(1) : null;
        final Function function = resolver.createFunction(overload, position, name, args, positions, frame.executionContext);
        try {
            if (role == CallRole.WINDOW_ROOT) {
                if (!(function instanceof WindowFunction)) {
                    throw SqlException.$(position, "non-window function called in window context");
                }
                if (frame.nestedWindowPosition >= 0) {
                    throw SqlException.emptyWindowContext(frame.nestedWindowPosition);
                }
            }
            // Some factories return a folded constant and close unused children.
            // Preserve that replacement rather than retaining false dependencies.
            final BoundExpression expression;
            if (function instanceof ConstantFunction && !ColumnType.isArray(function.getType())) {
                for (int i = 0, n = arguments.size(); i < n; i++) {
                    arguments.getQuick(i).walk(foldedReferenceRecorder);
                }
                expression = markSource(constant(function, position),
                        describeCall(overload, name, function.getType(), BoundExpression.functionFlags(function), position));
                dropLeaves(callLeafMark(), leafMark());
            } else if (first != null && isConnective(name) && (function == first || function == second)
                    && RequirementFact.firstAdministrative(arguments.getQuick(function == first ? 1 : 0)) == null) {
                // A connective with a constant operand returns its other operand. One whose constant operand a fold
                // made of an administrative call keeps its description, which shows the call master builds, as a call
                // a factory folds into its constant result keeps it, see ConstantExpression.getAdministrativeFact().
                arguments.getQuick(function == first ? 1 : 0).walk(foldedReferenceRecorder);
                expression = arguments.getQuick(function == first ? 0 : 1);
            } else {
                final int flags = role == CallRole.WINDOW_ROOT ? callFlags(function, arguments) | windowContextFlags(frame.executionContext.getWindowContext())
                        : callFlags(function, arguments);
                expression = describeCall(overload, name, function.getType(), flags, position);
            }
            pushCall(name, role, isSetOperation, expression);
            return function;
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
    }

    private Function createOuterColumn(ExpressionNode node) throws SqlException {
        final long found = findOuterColumn(node);
        if (found == -1) {
            return null;
        }
        final OutputSchema outer = ctx.scope().outerScopes.getQuick(Numbers.decodeHighInt(found));
        final int index = Numbers.decodeLowInt(found);
        final int columnId = outer.getColumnId(index);
        final int type = outer.getColumnType(index);
        ctx.scope().outerColumnIds.add(columnId);
        frame.preparation.isRebuildRequired = true;
        push(
                ctx.planNodes.outerColumns.next().of(columnId, type, node.position, outer.isSymbolTableStatic(index)),
                leafMark()
        );
        return FunctionInstantiator.createColumnLeaf(node.position, columnId, index, type, outer);
    }

    private Function createParameter(ExpressionNode node) throws SqlException {
        final BindVariableService service = frame.executionContext.getBindVariableService();
        final boolean isPredefined;
        final Function parameter;
        if (node.token.charAt(0) == ':') {
            isPredefined = service != null && service.getFunction(node.token) != null;
            parameter = resolver.createBindVariable(node.position, node.token, frame.executionContext);
        } else {
            final int index = FunctionResolver.bindVariableIndex(node.position, node.token);
            isPredefined = service != null && service.getFunction(index) != null;
            parameter = resolver.createIndexedBindVariable(index, node.position, frame.executionContext);
        }
        captureParameter(parameter, node, isPredefined);
        return parameter;
    }

    /**
     * Describes the call the binder resolves now over its bound arguments. A call whose factory needs the Enterprise
     * security context of the caller records the fact, as the resolver admitted it, on its description, and every
     * fold that evaluates the call records it on the constant it makes, see
     * {@link ConstantExpression#getAdministrativeFact()}: binding admits such a call in a sub-query nested in a view's
     * PIVOT IN subquery, see {@link #bindSubquery}, and code generation rejects it where it adopts or builds the
     * description while it generates that subquery, see {@link RequirementFact#firstAdministrative}.
     */
    private FunctionExpression describeCall(FunctionFactoryDescriptor overload, CharSequence name, int type, int flags, int position) throws SqlException {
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
     * The value of the call over two distinct values of the operand's type, the one at {@code operandIndex} and another
     * at every other argument: an {@link TemporalReading#EXACT} argument that spells no value of the operand's type
     * compares with every operand value as a distinct value does, see {@link #canonicalizeTemporalConstant}.
     */
    private Function distinctValueComparison(FunctionFactoryDescriptor overload, int operandIndex, int operandType, int position) throws SqlException {
        distinctValues.clear();
        distinctPositions.clear();
        for (int i = 0, n = overload.getSigArgCount(); i < n; i++) {
            final long value = i == operandIndex ? 0 : 1;
            distinctValues.add(operandType == ColumnType.DATE ? DateConstant.newInstance(value) : TimestampConstant.newInstance(value, operandType));
            distinctPositions.add(position);
        }
        final Function comparison;
        try {
            comparison = overload.getFactory().newInstance(position, distinctValues, distinctPositions,
                    frame.executionContext.getCairoEngine().getConfiguration(), frame.executionContext);
        } finally {
            distinctValues.clear();
            distinctPositions.clear();
        }
        try {
            return BooleanConstant.of(comparison.getBool(null));
        } finally {
            Misc.free(comparison);
        }
    }

    /**
     * Closes and removes the column leaves at {@code [from, to)} of the preparation: a fold dropped the operand they
     * belong to, so the bound description no longer reads them.
     */
    private void dropLeaves(int from, int to) {
        if (from < to) {
            closeLeaves(from, to);
            frame.preparation.leaves.remove(from, to - 1);
        }
    }

    /**
     * Makes a frame current for a root that binds in {@code role} over {@code input}: a root that binds while another
     * does, the root of a sub-query of an expression, binds in a frame above it.
     * <p>
     * A root begins only where no call of the enclosing root is resolving: before the enclosing root's walk, as the
     * BETWEEN lower bound does, or at a QUERY leaf, which the walk visits before the call over it resolves. Frames share
     * the scratch of the call resolving now, {@code arguments}, {@code argumentLeafMarks}, {@code argumentPositions},
     * {@code callFunctions} and {@code callPositions}: each call refills it, so the calls of a nested root would
     * overwrite the scratch of a call resolving around them.
     */
    private void enterFrame(BindingRole role, OutputSchema input, CharSequence inputAlias, SqlExecutionContext executionContext) {
        assert !isCallResolving : "a root begins while a call resolves";
        if (frameCount == frames.size()) {
            frames.add(new ExpressionFrame());
        }
        frame = frames.getQuick(frameCount++).of(role, input, inputAlias, executionContext);
    }

    private void exitFrame() {
        frame.clear();
        frameCount--;
        frame = frameCount > 0 ? frames.getQuick(frameCount - 1) : null;
    }

    /**
     * The column the literal names in the innermost enclosing lateral scope that defines it, as
     * {@link Numbers#encodeLowHighInts} of its index in that scope and the scope's index in
     * {@link BindScope#outerScopes}, or -1.
     */
    private long findOuterColumn(ExpressionNode node) {
        final ObjList<OutputSchema> outerScopes = ctx.scope().outerScopes;
        for (int i = outerScopes.size() - 1; i > -1; i--) {
            final int index = findColumn(node, outerScopes.getQuick(i), null);
            if (index > -1) {
                return Numbers.encodeLowHighInts(index, i);
            }
        }
        return -1;
    }

    /**
     * The sub-query low bound of the first conjunct that compares a native timestamp column BETWEEN two sub-queries,
     * conjuncts left to right, or null.
     */
    private ExpressionNode findTimestampBetweenLowerBound(ExpressionNode node) {
        if (node.isAnd()) {
            final ExpressionNode lo = findTimestampBetweenLowerBound(node.lhs);
            return lo != null ? lo : findTimestampBetweenLowerBound(node.rhs);
        }
        final ExpressionNode conjunct = unwrapNot(node);
        if (conjunct.paramCount == 3 && SqlKeywords.isBetweenKeyword(conjunct.token)
                && conjunct.args.getQuick(0).type == ExpressionNode.QUERY
                && conjunct.args.getQuick(1).type == ExpressionNode.QUERY
                && conjunct.args.getQuick(2).type == ExpressionNode.LITERAL) {
            final int columnIndex = findColumn(conjunct.args.getQuick(2), frame.input, frame.inputAlias);
            if (columnIndex >= 0 && isNativeTimestampColumn(frame.input.getColumnId(columnIndex))) {
                return conjunct.args.getQuick(1);
            }
        }
        return null;
    }

    private void finish(Function function) throws SqlException {
        final int index = expressionStack.size() - 1;
        final BoundExpression expression = expressionStack.getQuick(index);
        final BoundExpression normalized = normalizeArgument(expression, function);
        if (normalized instanceof ConstantExpression) {
            expression.walk(foldedReferenceRecorder);
            dropLeaves(expressionLeafMarks.getQuick(index), leafMark());
        }
        expressionStack.setQuick(index, normalized);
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

    private Function foldArgument(int index, Function function, int position) throws SqlException {
        final Function argument = resolver.foldArgument(function, position);
        try {
            if (argument instanceof ConstantFunction && !(argument instanceof TypeConstant)) {
                final BoundExpression expression = arguments.getQuick(index);
                expression.walk(foldedReferenceRecorder);
                if (ColumnType.isArray(argument.getType())) {
                    arguments.setQuick(index, normalizeArgument(expression, argument));
                } else {
                    arguments.setQuick(index, markSource(constant(argument, position), expression));
                    closeLeaves(argumentLeafMarks.getQuick(index), index > 0 ? argumentLeafMarks.getQuick(index - 1) : leafMark());
                }
            }
            return argument;
        } catch (Throwable th) {
            Misc.free(argument, th);
            throw th;
        }
    }

    private Function foldRoot(Function function, int position) throws SqlException {
        final Function root = resolver.foldRoot(function, position);
        try {
            finish(root);
            return root;
        } catch (Throwable th) {
            Misc.free(root, th);
            throw th;
        }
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

    private boolean isNativeTimestampColumn(int columnId) {
        final OutputSchema input = frame.input;
        return frame.nativeTimestampIds != null ? frame.nativeTimestampIds.contains(columnId)
                : input.getTimestampIndex() >= 0 && columnId == input.getColumnId(input.getTimestampIndex());
    }

    /**
     * Whether the root binds on its own and over no columns, see {@link BindingRole#STANDALONE}.
     */
    private boolean isStandaloneRole() {
        return frame.role == BindingRole.STANDALONE || frame.role == BindingRole.TABLE_FUNCTION;
    }

    /**
     * Whether a comparison constant already holds a value at the operand's precision: its type is the operand's.
     */
    private static boolean isOperandTyped(ObjList<Function> args, int index, int operandType) {
        return args.getQuick(index).getType() == operandType;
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
     * The number of column leaves of the preparation, where the leaves of the next bound operand start.
     */
    private int leafMark() {
        assert frame != null : "a leaf binds outside a root";
        return frame.preparation.leaves.size();
    }

    /**
     * The constant a literal binds as; a floating-point one keeps the text it is spelled in.
     */
    private ConstantExpression literal(Function function, int position, CharSequence token) {
        final ConstantExpression constant = constant(function, position).markLiteral(null);
        final int tag = ColumnType.tagOf(constant.getDataType());
        return token != null && (tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT) ? constant.withLiteralText(Chars.toString(token)) : constant;
    }

    /**
     * Records each column reference of the node's operands, at any depth, that names the timestamp column as read
     * through dateadd(unit, stride, timestamp), see {@link ExpressionFrame#projectedOffsetColumns}.
     */
    private void markTimestampColumns(ExpressionNode node, CharSequence unit, int stride, int timestampIndex) {
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            final ExpressionNode operand = node.operandAt(i);
            if (operand == null) {
                continue;
            }
            if (operand.type != ExpressionNode.LITERAL) {
                markTimestampColumns(operand, unit, stride, timestampIndex);
            } else if (findColumn(operand, frame.input, frame.inputAlias) == timestampIndex) {
                frame.projectedOffsetColumns.add(operand);
                frame.projectedOffsetUnits.add(unit);
                frame.projectedOffsetStrides.add(stride);
            }
        }
    }

    /**
     * Replaces each stand-in among the arguments of a call the binder constructs with the constant it stands in for,
     * which the function may keep.
     */
    private void materializeCanonicalTimestamps(ObjList<Function> args) {
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            if (args.getQuick(i) instanceof CanonicalTimestampConstant canonical) {
                args.setQuick(i, canonical.materialize());
            }
        }
    }

    private CursorExpression nextCursor() {
        return ctx.planNodes.cursors.next();
    }

    private BoundExpression normalizeArgument(BoundExpression expression, Function function) throws SqlException {
        if (function instanceof TypeConstant) {
            return expression;
        }
        if (expression instanceof CursorExpression cursor && function instanceof BooleanSubQueryFunction) {
            return nextCursor().ofBoolean(cursor, BoundExpression.functionFlags(function) & (cursor.getFunctionFlags() | ~BoundExpression.STABLE_WITHIN_EXECUTION));
        }
        if (ColumnType.isArray(function.getType()) && expression instanceof FunctionExpression call
                && (call.getDataType() != function.getType() || call.getFunctionFlags() != callFlags(function, call.getArguments()))) {
            ctx.tmpArguments.clear();
            ctx.tmpPositions.clear();
            try {
                for (int i = 0; i < call.getArgumentCount(); i++) {
                    ctx.tmpArguments.add(call.argumentAt(i));
                    ctx.tmpPositions.add(call.getArgumentPosition(i));
                }
                final FunctionExpression normalized = MonotonicTimestampFunctionFactory.recordOrderFacts(ctx.planNodes.functions.next().of(
                                call.getOverload(), ctx.tmpArguments, ctx.tmpPositions, function.getType(), callFlags(function, ctx.tmpArguments),
                                call.getPosition()), constantArguments)
                        .setAdministrativeFact(call.getAdministrativeFact());
                return call.isPolicyPredicate() ? normalized.markPolicyPredicate() : normalized;
            } finally {
                ctx.tmpArguments.clear();
                ctx.tmpPositions.clear();
            }
        }
        if (function instanceof ConstantFunction && !ColumnType.isArray(function.getType()) && (!(expression instanceof ConstantExpression)
                || expression.getDataType() != function.getType())) {
            final ConstantExpression normalized = markSource(constant(function, expression.getPosition()), expression);
            return ColumnType.isTimestamp(function.getType()) && expression instanceof ConstantExpression original
                    ? normalized.withTimestampText(original.getText()) : normalized;
        }
        if (expression instanceof BindVariableExpression parameter && expression.getDataType() != function.getType()) {
            return ctx.planNodes.parameters.next().of(parameter.getName(), function.getType(), BoundExpression.functionFlags(function), parameter.getPosition(), parameter.isDirectReference());
        }
        return expression;
    }

    private Function popFunction() {
        positionStack.setPos(positionStack.size() - 1);
        return functionStack.popLast();
    }

    /**
     * Hands each constant argument and column leaf of a call left unconstructed to the prepared functions, which own
     * it until the generator adopts it for the call's description, so generation does not build it again. A
     * fixed-size literal is the exception: the generator builds it from its description, which costs less than
     * preparing it. The caller frees the remaining arguments; on failure this frees every argument it has not handed
     * over.
     */
    private void prepareUnconstructedArguments(ObjList<Function> args) {
        try {
            for (int i = 0, n = args.size(); i < n; i++) {
                final Function arg = args.getQuick(i);
                final BoundExpression argument = arguments.getQuick(i);
                if (arg instanceof ConstantFunction && !(arg instanceof TypeConstant) && argument instanceof ConstantExpression constant
                        && (!constant.isLiteral() || ColumnType.isVarSize(constant.getDataType())) && constant.getDataType() == arg.getType()) {
                    final PreparedFunctions.Entry entry = ctx.preparedFunctions.begin();
                    ctx.preparedFunctions.describe(entry, constant);
                    ctx.preparedFunctions.own(entry, arg instanceof CanonicalTimestampConstant canonical ? canonical.materialize() : arg);
                    args.setQuick(i, null);
                } else if (arg instanceof BindableColumn leaf && leaf.isOpen() && argument instanceof ColumnExpression column
                        && column.getColumnId() == leaf.getColumnId() && column.getDataType() == leaf.getType()) {
                    final ObjList<BindableColumn> leaves = frame.preparation.leaves;
                    int index = leaves.size() - 1;
                    while (index >= 0 && leaves.getQuick(index) != leaf) {
                        index--;
                    }
                    if (index >= 0) {
                        final PreparedFunctions.Entry entry = ctx.preparedFunctions.begin();
                        ctx.preparedFunctions.describe(entry, column);
                        entry.leaves.add(leaf);
                        ctx.preparedFunctions.own(entry, leaf);
                        leaves.remove(index);
                        args.setQuick(i, null);
                    }
                }
            }
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }
    }

    /**
     * Pushes a bound operand with the leaf mark where its leaves start; folds drop leaves by these marks.
     */
    private void push(BoundExpression expression, int leafMark) {
        expressionStack.add(expression);
        expressionLeafMarks.add(leafMark);
    }

    private void pushArgument(BoundExpression argument) throws SqlException {
        pushFunction(pushReplacement(argument, argument.getPosition()), argument.getPosition());
    }

    private BoundExpression pushCall(CharSequence name, CallRole role, boolean isSetOperation, BoundExpression expression) {
        if (isSetOperation && expression instanceof FunctionExpression call && SqlKeywords.isInKeyword(name)) {
            call.markSetOperation();
        }
        final BoundExpression pushed = role == CallRole.PROJECTED_OFFSET && expression instanceof FunctionExpression call
                ? ctx.planNodes.functions.next().ofProjectedOffset(call) : expression;
        push(pushed, callLeafMark());
        return pushed;
    }

    private void pushFunction(Function function, int position) {
        functionStack.add(function);
        positionStack.add(position);
    }

    /**
     * Pushes an already-bound expression as the operand at the position: a column reads a fresh leaf, anything else
     * is built from its selected overloads.
     */
    private Function pushReplacement(BoundExpression replacement, int position) throws SqlException {
        final OutputSchema input = frame.input;
        if (!(replacement instanceof ColumnExpression column)) {
            // Leaves of a reconstructed subtree carry this layout's indexes.
            if (replacement instanceof FunctionExpression || replacement instanceof CursorExpression || replacement instanceof OuterColumnExpression) {
                frame.preparation.isRebuildRequired = true;
            }
            final Function function = ctx.functionInstantiator.rebuild(replacement, input, frame.executionContext);
            push(replacement, leafMark());
            return function;
        }
        final int index = input.getColumnIndexById(column.getColumnId());
        if (index < 0 || input.getColumnType(index) != column.getDataType()) {
            throw new IllegalStateException("bound expression replacement input has changed");
        }
        final int mark = leafMark();
        final Function leaf = frame.preparation.addColumn(
                FunctionInstantiator.createColumnLeaf(position, column.getColumnId(), index, column.getDataType(), input));
        push(ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), position,
                column.isDirectReference(), column.isCast()), mark);
        return leaf;
    }

    private boolean referencesColumn(ExpressionNode node, int index) {
        if (node == null) {
            return false;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return findColumn(node, frame.input, frame.inputAlias) == index;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (referencesColumn(node.operandAt(i), index)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Replaces a comparison constant, which the canonicalization read at {@code index}, see {@link #readTemporalConstant},
     * by a value of {@code type}, the operand's precision or the finer one a single BETWEEN bound keeps. Text that
     * spells the value as a timestamp literal stays the argument's description, see {@link ComparedInstant#isLiteralOf},
     * so normalization attaches it to the converted constant, which shows it, and consumers read it at their own
     * precision; any other text gives way to the value: text rounded to the value no longer spells it, and an epoch
     * number or a zone date spells its instant only in the operand's unit.
     */
    private void replaceTemporalConstant(ObjList<Function> args, int index, long value, int type) {
        final Function replacement = type == ColumnType.DATE ? DateConstant.newInstance(value)
                : value == Numbers.LONG_NULL ? TimestampConstant.newInstance(value, type) : canonicalTimestamp(value, type);
        Misc.free(args.getQuick(index));
        args.setQuick(index, replacement);
        final BoundExpression argument = arguments.getQuick(index);
        if (literalText(argument) == null || !argumentInstants.getQuick(index).isLiteralOf(value, type)) {
            arguments.setQuick(index, constant(replacement, argument.getPosition()).markLiteral()
                    .withAdministrativeFact(RequirementFact.firstAdministrative(argument)));
        }
    }

    private Function resolveCall(ExpressionNode node, int count) throws SqlException {
        return resolveCall(node.token, node.position, callRole(node), node.type == ExpressionNode.SET_OPERATION, count);
    }

    /**
     * Resolves the call over its top operands, see {@link #resolveOverOperands}, during which no root may begin, see
     * {@link #enterFrame}.
     */
    private Function resolveCall(CharSequence name, int position, CallRole role, boolean isSetOperation, int count) throws SqlException {
        isCallResolving = true;
        try {
            return resolveOverOperands(name, position, role, isSetOperation, count);
        } finally {
            isCallResolving = false;
        }
    }

    /**
     * Resolves the call over its top operands: folds constant arguments, selects the overload, applies the checks
     * of the call's place in the tree and the argument coercions, then builds its description and function.
     */
    private Function resolveOverOperands(CharSequence name, int position, CallRole role, boolean isSetOperation, int count) throws SqlException {
        beginArguments(count);
        // A float literal's spelling selects its exact DECIMAL cast, as in SQL text.
        final CharSequence literal = count == 2 && arguments.getQuick(0) instanceof ConstantExpression constant ? constant.getLiteralText() : null;
        final int literalPosition = literal != null ? arguments.getQuick(0).getPosition() : 0;
        ObjList<Function> args = null;
        IntList positions = null;
        if (count > 0) {
            args = callFunctions;
            positions = callPositions;
            args.clear();
            args.setPos(count);
            positions.clear();
            positions.setPos(count);
            for (int i = 0; i < count; i++) {
                final int argPosition = positionStack.getLast();
                Function arg = popFunction();
                try {
                    arg = foldArgument(i, arg, argPosition);
                } catch (Throwable th) {
                    Misc.freeObjList(args, th);
                    throw th;
                }
                args.setQuick(i, arg);
                positions.setQuick(i, argPosition);
                FunctionResolver.rejectAggregateArgument(args, i, argPosition);
            }
            FunctionResolver.wrapRuntimeConstants(args);
            try {
                typeTimestampComparedOperands(name, args);
            } catch (Throwable th) {
                Misc.freeObjList(args, th);
                throw th;
            }
        }
        if (role == CallRole.WINDOW_ROOT) {
            try {
                validateSubsampleArguments(frame.root, args, positions);
            } catch (Throwable th) {
                Misc.freeObjList(args, th);
                throw th;
            }
        }
        final FunctionExpression symbolText = symbolText(args);
        final Function symbol = symbolText != null ? textSymbol(symbolText, args.getQuick(0)) : null;
        resolver.resolveCastOrOverload(resolution, name, position, args, positions, literal, literalPosition,
                symbol, symbol != null && isSymbolTableStatic(symbolText.argumentAt(0), symbol), frame.executionContext);
        final Function cast = resolution.getCast();
        if (cast != null) {
            assert args != null : "a CAST resolves with its arguments";
            return cast == args.getQuick(0) ? returnCastArgument(cast, args, position) : captureConstant(cast, position, null);
        }
        if (resolution.isSymbolTextDropped()) {
            // The call reads the SYMBOL in place of its text. The function of a text the binder built wraps the
            // SYMBOL's and holds nothing else; a text it left unconstructed leaves the SYMBOL to be built with the call.
            arguments.setQuick(0, symbolText.argumentAt(0));
            if (!unconstructedIndex.excludes(symbolText)) {
                addUnconstructed(symbolText.argumentAt(0));
            }
        }
        final FunctionFactoryDescriptor selected = resolution.getOverload();
        final FunctionFactoryDescriptor overload = isPolicyBinding ? selected.getPolicyVariant() : selected;
        validateFactory(overload, role, position, args);
        resolver.coerceArguments(resolution, overload, position, name, args, positions, this, frame.executionContext);
        captureImplicitConversions(args, positions);
        return createFunction(overload, name, position, role, isSetOperation, args, positions);
    }

    private Function returnCastArgument(Function function, ObjList<Function> args, int position) throws SqlException {
        try {
            final BoundExpression argument = normalizeArgument(arguments.getQuick(0), function);
            // No runtime cast is needed, but diagnostics must retain the CAST's
            // source position without mutating the already captured argument.
            final BoundExpression repositioned = switch (argument) {
                case ColumnExpression column ->
                        ctx.planNodes.columns.next().of(column.getColumnId(), column.getDataType(), position, false, true);
                case OuterColumnExpression outer -> ctx.planNodes.outerColumns.next().of(
                        outer.getColumnId(), outer.getDataType(), position, outer.isSymbolTableStatic()
                );
                case BindVariableExpression parameter ->
                        ctx.planNodes.parameters.next().of(parameter.getName(), parameter.getDataType(), parameter.getFunctionFlags(), position, false);
                case FunctionExpression call -> ctx.planNodes.functions.next().of(call, position);
                // a scalar sub-query reports its row-count errors at its own position
                case CursorExpression cursor -> ctx.planNodes.cursors.next().of(cursor);
                default ->
                        constant(function, position).withAdministrativeFact(RequirementFact.firstAdministrative(argument));
            };
            if (!unconstructedIndex.excludes(argument)) {
                addUnconstructed(repositioned);
            }
            push(repositioned, callLeafMark());
            args.clear();
            return function;
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }
    }

    /**
     * Rewrites a well-formed and_offset(predicate, unit, offset) into the predicate, whose timestamp column references
     * bind as dateadd(unit, -offset, timestamp), see {@link ExpressionFrame#projectedOffsetColumns}, which interval
     * extraction inverts as a projected offset. Any other and_offset stays unknown to the function parser.
     */
    private void rewriteAndOffsets(ExpressionNode node) {
        if (node == null) {
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            rewriteAndOffsets(node.operandAt(i));
        }
        if (node.type != ExpressionNode.FUNCTION || node.args.size() != 3 || !Chars.equalsIgnoreCase(node.token, "and_offset")) {
            return;
        }
        final ExpressionNode predicate = node.args.getQuick(2);
        final int timestampIndex = frame.input.getTimestampIndex();
        final ExpressionNode unit = node.args.getQuick(1);
        final int unitLength = unit.token == null ? 0 : unit.token.length();
        if (timestampIndex < 0 || !referencesColumn(predicate, timestampIndex) || unit.type != ExpressionNode.CONSTANT
                || unitLength != 1 && (unitLength != 3 || unit.token.charAt(0) != '\'' || unit.token.charAt(2) != '\'')) {
            return;
        }
        final int offset;
        try {
            offset = Numbers.parseInt(node.args.getQuick(0).token);
        } catch (NumericException e) {
            return;
        }
        if (offset == Numbers.INT_NULL) {
            return;
        }
        markTimestampColumns(predicate, unit.token, -offset, timestampIndex);
        node.copyFrom(predicate);
    }

    /**
     * The result type the selected overload declares when the call may need no construction while binding: an
     * audited scalar over columns and other such callArguments, with type operands and constants beside them. Construction
     * over non-constant arguments cannot vary in type with argument values; the factory vets the arguments on
     * admission ({@link FunctionResolver#admitUnconstructed}). {@link ColumnType#UNDEFINED} when the call must be
     * constructed.
     */
    private int staticResultType(FunctionFactoryDescriptor overload, CallRole role, int count) {
        final FunctionFactory factory = overload.getFactory();
        if (count == 0 || !overload.isRelocatableScalar() || overload.isCase() || overload.isSwitch()
                || factory.isGroupBy() || factory.isWindow() || factory.isCursor() || role == CallRole.WINDOW_ROOT || role == CallRole.AGGREGATE_ROOT) {
            return ColumnType.UNDEFINED;
        }
        boolean hasVariableArgument = false;
        argumentTypes.clear();
        for (int i = 0; i < count; i++) {
            final BoundExpression argument = arguments.getQuick(i);
            final int type = argument.getDataType();
            if (!(argument instanceof TypeExpression) && !(argument instanceof ConstantExpression)) {
                if (ColumnType.isArray(type) || (argument.getFunctionFlags() & ~BoundExpression.NO_PARALLELISM) != BoundExpression.STABLE_WITHIN_EXECUTION
                        || !(argument instanceof ColumnExpression && BindableColumn.isBindableType(type) || !unconstructedIndex.excludes(argument))) {
                    return ColumnType.UNDEFINED;
                }
                hasVariableArgument = true;
            }
            argumentTypes.add(type);
        }
        if (!hasVariableArgument) {
            return ColumnType.UNDEFINED;
        }
        final int type = factory.getResultType(argumentTypes);
        return ColumnType.isArray(type) || ColumnType.isCursor(type) ? ColumnType.UNDEFINED : type;
    }

    /**
     * Reads the comparison constant at {@code index}, a TIMESTAMP or DATE constant or constant text, as the instant it
     * spells for a comparison with values of the driver's type, which it records for the argument, see
     * {@link #argumentInstant}: text by the rule a comparison reads text by, see {@link ComparedInstant#ofText}, NULL
     * text as NULL, and any other constant as its value at its own type.
     *
     * @throws NumericException when the text spells no instant
     */
    private ComparedInstant readTemporalConstant(ObjList<Function> args, int index, TimestampDriver driver) throws NumericException {
        final Function constant = args.getQuick(index);
        final int type = constant.getType();
        final CharSequence text = literalText(arguments.getQuick(index));
        final ComparedInstant instant = argumentInstant(index);
        if (text != null) {
            return instant.ofText(driver, text);
        }
        return isCaseText(type) ? instant.ofNull(driver)
                : instant.of(type == ColumnType.DATE ? constant.getDate(null) : constant.getTimestamp(null), type);
    }

    /**
     * Reads the constant at {@code index} that a comparison compares with values of the driver's type as
     * {@link #readTemporalConstant} reads it, and raises where the comparison binds the error of text that spells no
     * instant, see {@link #timestampTextError}, and of an instant outside the range of the driver's precision.
     */
    private ComparedInstant readComparedConstant(CharSequence operator, ObjList<Function> args, int index, TimestampDriver driver)
            throws SqlException {
        final BoundExpression argument = arguments.getQuick(index);
        final ComparedInstant constant;
        try {
            constant = readTemporalConstant(args, index, driver);
        } catch (NumericException e) {
            throw timestampTextError(operator, index, literalText(argument), argument.getPosition());
        }
        try {
            constant.getCeil(driver);
        } catch (ImplicitCastException e) {
            throw SqlException.$(argument.getPosition(), e.getFlyweightMessage());
        }
        return constant;
    }

    /**
     * Replaces constant text by the constant of the instant it spells, at {@code type}, which keeps the text, or by the
     * NULL of {@code operandType} for NULL text; leaves any other constant as it is.
     */
    private void replaceTextConstant(ObjList<Function> args, int index, boolean isText, long value, int type, int operandType) {
        if (isText) {
            replaceTemporalConstant(args, index, value, value == Numbers.LONG_NULL ? operandType : type);
        }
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
     * The first argument of the call when it is the text of a SYMBOL, see {@link FunctionFactory#isSymbolText()}, which
     * the resolver may bind the call over in its place, see {@link FunctionResolver#resolveCastOrOverload}; null for any
     * other first argument.
     */
    private @Nullable FunctionExpression symbolText(@Nullable ObjList<Function> args) {
        return args != null && arguments.getQuick(0) instanceof FunctionExpression text && text.getOverload().getFactory().isSymbolText()
                ? text : null;
    }

    /**
     * The function that stands for the SYMBOL the text is of in the overload selection, see
     * {@link FunctionResolver#resolveCastOrOverload}: the SYMBOL's own function, which the built function of the text
     * wraps, or a function of the SYMBOL's type where the binder left the text unconstructed; null where a fold made
     * the function of the text another function.
     */
    private @Nullable Function textSymbol(FunctionExpression text, Function function) {
        final BoundExpression symbol = text.argumentAt(0);
        if (!unconstructedIndex.excludes(text)) {
            //noinspection resource
            return ctx.planNodes.staticTypes.next().of(symbol.getDataType(), (symbol.getFunctionFlags() & BoundExpression.NO_PARALLELISM) == 0);
        }
        return function instanceof UnaryFunction unary && unary.getArg() instanceof SymbolFunction symbolFunction ? symbolFunction : null;
    }

    /**
     * Whether the SYMBOL {@code symbol} binds to reads a static symbol table, as its built function reports, or, for a
     * column, as the input records; false for any other SYMBOL the binder left unconstructed.
     */
    private boolean isSymbolTableStatic(BoundExpression symbol, Function function) {
        if (function instanceof SymbolFunction symbolFunction) {
            return symbolFunction.isSymbolTableStatic();
        }
        if (symbol instanceof ColumnExpression column) {
            final OutputSchema input = frame.input;
            return input.isSymbolTableStatic(input.getColumnIndexById(column.getColumnId()));
        }
        return false;
    }

    private void typeQuotedCharAsText(ObjList<Function> args, int index) {
        if (arguments.getQuick(index) instanceof ConstantExpression constant && constant.getDataType() == ColumnType.CHAR
                && constant.isQuotedLiteral()) {
            final Function text = StrConstant.fromValue(String.valueOf(args.getQuick(index).getChar(null)));
            Misc.free(args.getQuick(index));
            args.setQuick(index, text);
            arguments.setQuick(index, constant(text, constant.getPosition()).markLiteral());
        }
    }

    /**
     * Types the operands compared with a TIMESTAMP or DATE operand, by a comparison, a BETWEEN or an IN list: a
     * quoted one-character literal as the text it spells, as a longer literal is, rather than as a CHAR; and an
     * untyped bind variable compared with a TIMESTAMP operand, or a BETWEEN bound of one, at the operand's
     * precision, so its value parses as the text literal it stands for rather than at the precision of the
     * overload's signature.
     */
    private void typeTimestampComparedOperands(CharSequence name, ObjList<Function> args) throws SqlException {
        final int count = args.size();
        final boolean isBetween = count == 3 && SqlKeywords.isBetweenKeyword(name);
        if (count > 1 && SqlKeywords.isInKeyword(name) || isBetween) {
            if (isTemporalOperand(args.getQuick(0))) {
                for (int i = 1; i < count; i++) {
                    typeQuotedCharAsText(args, i);
                }
            }
        } else if (count == 2 && FunctionResolver.isTemporalComparisonOperator(name)) {
            for (int i = 0; i < 2; i++) {
                if (isTemporalOperand(args.getQuick(1 - i))) {
                    typeQuotedCharAsText(args, i);
                }
            }
        }
        if (!isBetween && (count != 2 || !FunctionResolver.isTemporalComparisonOperator(name))) {
            return;
        }
        final int type = args.getQuick(isBetween || args.getQuick(1).isUndefined() ? 0 : 1).getType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP) {
            return;
        }
        for (int i = 0; i < count; i++) {
            if (args.getQuick(i).isUndefined()) {
                args.getQuick(i).assignType(type, frame.executionContext.getBindVariableService());
            }
        }
    }

    /**
     * Has the factory check the first column of each sub-query among the first {@code count} arguments, see
     * {@link FunctionFactory#validateCursorColumn}.
     */
    private void validateCursorColumns(FunctionFactory factory, int count) throws SqlException {
        for (int i = 0; i < count; i++) {
            if (arguments.getQuick(i) instanceof CursorExpression cursor) {
                factory.validateCursorColumn(i, cursor.getPlan().getOutput().getColumnType(0),
                        SqlBinder.getOutputColumnPosition(cursor.getPlan(), 0));
            }
        }
    }

    /**
     * Rejects an overload the call's place in the tree does not admit: an aggregate outside its aggregate root, a
     * non-window function at the window root, a window function outside a window. A window function directly under
     * the window root is reported where the window is constructed.
     */
    private void validateFactory(FunctionFactoryDescriptor overload, CallRole role, int position, ObjList<Function> args) throws SqlException {
        final FunctionFactory factory = overload.getFactory();
        if (role != CallRole.AGGREGATE_ROOT && role != CallRole.WINDOW_ROOT && factory.isGroupBy()) {
            final SqlException exception = role != CallRole.ROOT
                    ? SqlException.$(position, "Aggregate function cannot be passed as an argument")
                    : frame.role == BindingRole.PREDICATE ? SqlException.$(position, "boolean expression expected")
                      : SqlException.$(position, "aggregate functions are not allowed in this context");
            Misc.freeObjList(args, exception);
            throw exception;
        }
        if (role == CallRole.WINDOW_ROOT && !factory.isWindow()) {
            final SqlException exception = SqlException.$(position, "non-window function called in window context");
            Misc.freeObjList(args, exception);
            throw exception;
        }
        if (role != CallRole.WINDOW_ROOT && role != CallRole.AGGREGATE_ROOT && factory.isWindow()) {
            if (role == CallRole.WINDOW_ARGUMENT) {
                if (frame.nestedWindowPosition < 0) {
                    frame.nestedWindowPosition = position;
                }
                return;
            }
            final SqlException exception = SqlException.emptyWindowContext(position);
            Misc.freeObjList(args, exception);
            throw exception;
        }
        if (role == CallRole.AGGREGATE_ROOT && !factory.isGroupBy() && !isStandaloneRole()
                && frame.role != BindingRole.CLASSIFYING_ROOT
                && !(frame.role == BindingRole.GROUP_BY_EXPRESSION && overload.isArrayElementWiseScalar())) {
            final IllegalStateException exception = new IllegalStateException("aggregate root is bound to a non-aggregate factory");
            Misc.freeObjList(args, exception);
            throw exception;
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
    private void validateSubsampleArguments(ExpressionNode node, ObjList<Function> args, IntList positions) throws SqlException {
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
                    SubsampleValidator.validatePositionTargetOrThrow(args.getQuick(0), positions.getQuick(0), false);
                }
            }
            case CADENCE -> {
                if (pendingIndex == 0) {
                    SubsampleValidator.validatePositionTargetOrThrow(args.getQuick(0), positions.getQuick(0), true);
                }
                if (args.size() == 2 && pendingIndex >= 0) {
                    SubsampleValidator.validateCadenceSeedOrThrow(args.getQuick(1), positions.getQuick(1));
                }
            }
            case EXTREMA, LTTB -> {
                if (pendingIndex == 1) {
                    SubsampleValidator.validatePositionTargetOrThrow(args.getQuick(2), positions.getQuick(2), false);
                }
                if (method == SampleByBinder.SubsampleMethod.LTTB && subsample.paramCount == 3) {
                    SubsampleValidator.validateLttbGapOrThrow(subsample.args.getQuick(2));
                }
            }
            case SDT -> {
                if (pendingIndex == 1) {
                    SubsampleValidator.validateSdtCompdev(args.getQuick(2), positions.getQuick(2));
                }
            }
        }
    }

    /**
     * Raises, where the comparison binds, the error of a TIMESTAMP or DATE constant the precision of the temporal
     * operand cannot hold, which the comparison would otherwise raise on the first row it reads.
     */
    private void validateTemporalConstant(ObjList<Function> args, int index, TimestampDriver driver) throws SqlException {
        final Function constant = args.getQuick(index);
        final int type = constant.getType();
        if (ColumnType.tagOf(type) != ColumnType.TIMESTAMP && type != ColumnType.DATE) {
            return;
        }
        try {
            driver.ceilFrom(type == ColumnType.DATE ? constant.getDate(null) : constant.getTimestamp(null), type);
        } catch (ImplicitCastException e) {
            throw SqlException.$(arguments.getQuick(index).getPosition(), e.getFlyweightMessage());
        }
    }

    /**
     * Raises, where the call binds, the error of a SYMBOL constant that the equality with a TIMESTAMP receives as a
     * SYMBOL and reads by the rule a comparison reads text by, see
     * {@link io.questdb.griffin.engine.functions.eq.EqSymTimestampFunctionFactory}, when it spells no timestamp; a
     * comparison reads any other constant text where it canonicalizes it, see {@link #readComparedConstant}, and a
     * membership test reads its members in {@link #canonicalizeTemporalMembers}.
     */
    private void validateTimestampText(FunctionFactoryDescriptor overload, CharSequence operator, ObjList<Function> args) throws SqlException {
        final int count = args == null ? 0 : args.size();
        if (count == 2 && FunctionResolver.isTemporalComparisonOperator(operator)) {
            for (int i = 0; i < 2; i++) {
                final Function symbol = args.getQuick(i);
                final int timestampType = args.getQuick(1 - i).getType();
                if (symbol.getType() == ColumnType.SYMBOL && symbol.isConstant() && ColumnType.tagOf(timestampType) == ColumnType.TIMESTAMP
                        && overload.getFactory().getComparedTimestampIndex(i) < 0) {
                    final CharSequence text = literalText(arguments.getQuick(i));
                    final TimestampDriver driver = ComparedInstant.getDriver(timestampType);
                    try {
                        comparedInstant.ofText(driver, text).getCeil(driver);
                    } catch (NumericException | ImplicitCastException e) {
                        throw timestampTextError(operator, i, text, arguments.getQuick(i).getPosition());
                    }
                }
            }
        }
    }

    private ExpressionNode windowRoot() {
        return frame.role == BindingRole.WINDOW ? frame.root : null;
    }

    static int callFlags(Function function, ObjList<BoundExpression> arguments) {
        int flags = BoundExpression.functionFlags(function);
        for (int i = 0, n = arguments.size(); i < n; i++) {
            flags &= arguments.getQuick(i).getFunctionFlags() | ~BoundExpression.STABLE_WITHIN_EXECUTION;
        }
        return flags;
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
            return getColumnIndexQuiet(input, null, name, 0, name.length());
        }
        final CharSequence qualifier = GenericLexer.unquote(name.subSequence(0, dot));
        if (input.hasColumnQualifiers()) {
            return getColumnIndexQuiet(input, qualifier, name, dot + 1, name.length());
        }
        return Chars.equalsIgnoreCaseNc(qualifier, inputAlias) ? getColumnIndexQuiet(input, null, name, dot + 1, name.length()) : -1;
    }

    /**
     * Whether the literal qualifies its name with a table that is not {@code input}'s, see {@link #isUnknownQualifier}.
     */
    static boolean hasUnknownQualifier(ExpressionNode node, OutputSchema input, CharSequence inputAlias) {
        final int dot = qualifierEnd(node, input);
        return dot > -1 && isUnknownQualifier(GenericLexer.unquote(node.token.subSequence(0, dot)), input, inputAlias);
    }

    /**
     * The error of a name whose table qualifier names no table of its input.
     */
    static SqlException invalidQualifier(int position) {
        return SqlException.$(position, "Invalid table name or alias");
    }

    static boolean isUnknownQualifier(CharSequence qualifier, OutputSchema input, CharSequence inputAlias) {
        if (input.hasColumnQualifiers()) {
            return !input.hasColumnQualifier(qualifier);
        }
        return !Chars.equalsIgnoreCaseNc(qualifier, inputAlias);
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
        return dot >= 0 && node.isQuoted && (columns == null || getColumnIndexQuiet(columns, null, name, 0, name.length()) >= 0) ? -1 : dot;
    }

    static int resolveColumn(ExpressionNode node, OutputSchema input, CharSequence inputAlias) throws SqlException {
        return checkColumn(node, findColumn(node, input, inputAlias), input, inputAlias);
    }

    /**
     * Binds an expression a clause evaluates once, on its own, see {@link BindingRole#STANDALONE}.
     */
    BoundExpression bindStandalone(ExpressionNode node, SqlExecutionContext executionContext) throws SqlException {
        return bind(node, BindingRole.STANDALONE, ctx.emptySchema, null, ColumnType.UNDEFINED, null, null, null, executionContext);
    }

    /**
     * Binds what follows as a part of an EXPIRE ROWS policy until {@link #exitPolicy}, which every read of a
     * materialized view applies, so that a row value the policy cannot convert reads as NULL rather than failing the
     * read. A call binds the policy variant of its overload, see {@link FunctionFactoryDescriptor#getPolicyVariant},
     * and text a parameter of another type receives converts through a conversion the bound tree records, which reads
     * a value as the conversion outside a policy does and a value that conversion rejects as NULL, see
     * {@link FunctionResolver#convertPolicyText}. Returns whether it bound a policy before, which {@link #exitPolicy}
     * restores.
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
     * The column references of the expressions the folds of the statement dropped, each as
     * {@code columnId << 32 | position}, with the position of the reference in the text.
     */
    LongList getFoldedReferences() {
        return foldedReferences;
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
        return found == -1 ? -1 : ctx.scope().outerScopes.getQuick(Numbers.decodeHighInt(found)).getColumnId(Numbers.decodeLowInt(found));
    }

    BoundExpression toBooleanSubquery(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor && ColumnType.tagOf(cursor.getPlan().getOutput().getColumnCount() == 1
                ? cursor.getPlan().getOutput().getColumnType(0) : ColumnType.UNDEFINED) == ColumnType.BOOLEAN) {
            return nextCursor().ofBoolean(cursor, BoundExpression.RUNTIME_CONSTANT | cursor.getFunctionFlags()
                    & (BoundExpression.STABLE_WITHIN_EXECUTION | BoundExpression.NON_DETERMINISTIC));
        }
        return expression;
    }

    void validateSampleByFill(
            FunctionExpression expression,
            CharSequence fillToken,
            int fillPosition,
            ExpressionNode aggregateNode
    ) throws SqlException {
        if (!(ctx.preparedRoot(expression) instanceof GroupByFunction function)) {
            throw new IllegalStateException("aggregate preparation is not a group-by function");
        }
        final CharSequence unsupportedFill = GroupByUtils.getUnsupportedSampleByFill(function, fillToken);
        if (unsupportedFill != null) {
            throw SqlException.$(fillPosition, "support for ").put(unsupportedFill)
                    .put(" fill is not yet implemented [function=").put(aggregateNode)
                    .put(", class=").put(function.getClass().getName()).put(']');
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
         * {@link FunctionBinder#createCompiledCursorFunction}, and that a call of a SELECT list resolves names over the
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
     * The state of one root the binder binds: its role, its input, the preparation that owns its built root and what
     * the rewrites of its role record.
     */
    private static final class ExpressionFrame implements Mutable {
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
        int nestedWindowPosition;
        PreparedFunctions.Entry preparation;
        ObjList<? extends BoundExpression> replacementColumns;
        ObjList<ExpressionNode> replacementNodes;
        // null for a call over bound arguments
        BindingRole role;
        ExpressionNode root;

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
            preparation = null;
            replacementColumns = null;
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
    }
}
