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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MillisTimestampDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.FunctionArray;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryBoundRefFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bool.BooleanSubQueryFunction;
import io.questdb.griffin.engine.functions.cast.CastByteToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastCharToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastGeoHashToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntervalToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToUuidFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastSymbolToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastUuidToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastUuidToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToUuidFunctionFactory;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.columns.BinColumn;
import io.questdb.griffin.engine.functions.columns.BooleanColumn;
import io.questdb.griffin.engine.functions.columns.ByteColumn;
import io.questdb.griffin.engine.functions.columns.CharColumn;
import io.questdb.griffin.engine.functions.columns.DateColumn;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.columns.DoubleColumn;
import io.questdb.griffin.engine.functions.columns.FloatColumn;
import io.questdb.griffin.engine.functions.columns.GeoByteColumn;
import io.questdb.griffin.engine.functions.columns.GeoIntColumn;
import io.questdb.griffin.engine.functions.columns.GeoLongColumn;
import io.questdb.griffin.engine.functions.columns.GeoShortColumn;
import io.questdb.griffin.engine.functions.columns.IPv4Column;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.IntervalColumn;
import io.questdb.griffin.engine.functions.columns.Long128Column;
import io.questdb.griffin.engine.functions.columns.Long256Column;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.RecordColumn;
import io.questdb.griffin.engine.functions.columns.ShortColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.columns.UuidColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.CharTypeConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.Constants;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal128Constant;
import io.questdb.griffin.engine.functions.constants.Decimal16Constant;
import io.questdb.griffin.engine.functions.constants.Decimal256Constant;
import io.questdb.griffin.engine.functions.constants.Decimal32Constant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.Decimal8Constant;
import io.questdb.griffin.engine.functions.constants.DecimalTypeConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoByteConstant;
import io.questdb.griffin.engine.functions.constants.GeoHashTypeConstant;
import io.questdb.griffin.engine.functions.constants.GeoIntConstant;
import io.questdb.griffin.engine.functions.constants.GeoLongConstant;
import io.questdb.griffin.engine.functions.constants.GeoShortConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.eq.EqTimestampKeyFunctionFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.IQueryModel;
import io.questdb.griffin.model.ScalarSubQueryCompileCache;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntList;
import io.questdb.std.IntStack;
import io.questdb.std.Long256Impl;
import io.questdb.std.LowerCaseAsciiCharSequenceHashSet;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.IdentityHashMap;

import static io.questdb.griffin.SqlKeywords.*;

public class FunctionParser implements PostOrderTreeTraversalAlgo.Visitor, Mutable {
    private static final Log LOG = LogFactory.getLog(FunctionParser.class);
    private static final int MATCH_EXACT_MATCH = 3;
    private static final int MATCH_FUZZY_MATCH = 1;
    // order of values matters here, partial match must have greater value than fuzzy match
    private static final int MATCH_NO_MATCH = 0;
    private static final int MATCH_PARTIAL_MATCH = 2;
    private static final int NODE_FLAG_HAS_COLUMN = 1;
    private static final int NODE_FLAG_HAS_VAR_SIZE_ARG = 4;
    private static final int NODE_FLAG_VAR_SIZE_CANDIDATE = 2;
    private static final LowerCaseAsciiCharSequenceHashSet NON_THROWING_UNARY_BINARY_FUNCS = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet NON_THROWING_UNARY_DATE_FUNCS = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet NON_THROWING_UNARY_NUMERIC_FUNCS = new LowerCaseAsciiCharSequenceHashSet();
    private static final LowerCaseAsciiCharSequenceHashSet NON_THROWING_UNARY_STR_FUNCS = new LowerCaseAsciiCharSequenceHashSet();
    private static final EqTimestampKeyFunctionFactory TIMESTAMP_KEY_EQ_FACTORY = new EqTimestampKeyFunctionFactory();
    private final CairoConfiguration configuration;
    private final SqlExecutionRequirements executionRequirements = new SqlExecutionRequirements();
    private final FunctionFactoryCache functionFactoryCache;
    private final ArrayDeque<Function> functionStack = new ArrayDeque<>();
    private final Long256Impl long256Sink = new Long256Impl();
    private final ArrayDeque<RecordMetadata> metadataStack = new ArrayDeque<>();
    private final IntList mutableArgPositions = new IntList();
    private final ObjList<Function> mutableArgs = new ObjList<>();
    private final IntStack nodeFlagsStack = new IntStack();
    private final IntStack positionStack = new IntStack();
    private final PostOrderTreeTraversalAlgo traverseAlgo = new PostOrderTreeTraversalAlgo();
    private final IntList undefinedVariables = new IntList();
    // Scoped map of already-compiled owner sub-query factories that worker clones may borrow without
    // recompiling their IQueryModel; nulled while recursively compiling an unborrowed sub-query.
    private @Nullable IdentityHashMap<IQueryModel, RecordCursorFactory> borrowedSubQueryFactories;
    private boolean cursorFunctionInstantiated;
    // Where the view metadata subquery check records requirements instead of rejecting them, or null, see
    // deferViewMetadataChecks()
    private SqlExecutionRequirements deferredViewMetadataRequirements;
    private int executionRequirementPosition = -1;
    private boolean hasRuntimeConst;
    private boolean hasThrowingConversion;
    private boolean hasVarSizeArgument;
    private boolean isLastFunctionNonThrowing;
    private boolean isNonThrowing;
    private boolean isTrackingNonThrowing;
    private boolean isTrackingVarSizeArgument;
    private String lastFunctionFactorySignature;
    private RecordMetadata metadata;
    private SqlCodeGenerator sqlCodeGenerator;
    private SqlExecutionContext sqlExecutionContext;

    public FunctionParser(CairoConfiguration configuration, FunctionFactoryCache functionFactoryCache) {
        this.configuration = configuration;
        this.functionFactoryCache = functionFactoryCache;
    }

    @NotNull
    public static Function createColumn(
            int position,
            CharSequence name,
            RecordMetadata metadata
    ) throws SqlException {
        final int index = SqlUtil.getColumnIndexQuiet(metadata, name);

        if (index == -1) {
            throw SqlException.invalidColumn(position, name);
        }

        int columnType = metadata.getColumnType(index);
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN -> BooleanColumn.newInstance(index);
            case ColumnType.BYTE -> ByteColumn.newInstance(index);
            case ColumnType.SHORT -> ShortColumn.newInstance(index);
            case ColumnType.CHAR -> new CharColumn(index);
            case ColumnType.INT -> IntColumn.newInstance(index);
            case ColumnType.LONG -> LongColumn.newInstance(index);
            case ColumnType.FLOAT -> FloatColumn.newInstance(index);
            case ColumnType.DOUBLE -> DoubleColumn.newInstance(index);
            case ColumnType.STRING ->
                // we cannot use a pooled StrColumn instance, because it is not thread-safe
                    new StrColumn(index);
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE ->
                // we cannot use a pooled VarcharColumn instance, because it is not thread-safe
                    new VarcharColumn(index);
            case ColumnType.SYMBOL -> new SymbolColumn(index, metadata.isSymbolTableStatic(index));
            case ColumnType.BINARY -> BinColumn.newInstance(index);
            case ColumnType.DATE -> DateColumn.newInstance(index);
            case ColumnType.TIMESTAMP -> TimestampColumn.newInstance(index, columnType);
            case ColumnType.RECORD -> new RecordColumn(index, metadata.getMetadata(index));
            case ColumnType.GEOBYTE -> GeoByteColumn.newInstance(index, columnType);
            case ColumnType.GEOSHORT -> GeoShortColumn.newInstance(index, columnType);
            case ColumnType.GEOINT -> GeoIntColumn.newInstance(index, columnType);
            case ColumnType.GEOLONG -> GeoLongColumn.newInstance(index, columnType);
            case ColumnType.NULL -> NullConstant.NULL;
            case ColumnType.LONG256 -> Long256Column.newInstance(index);
            case ColumnType.LONG128 -> Long128Column.newInstance(index);
            case ColumnType.UUID -> UuidColumn.newInstance(index);
            case ColumnType.IPv4 -> IPv4Column.newInstance(index);
            case ColumnType.INTERVAL -> IntervalColumn.newInstance(index, columnType);
            case ColumnType.ARRAY -> new ArrayColumn(index, columnType);
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> new DecimalColumn(index, columnType);
            default -> throw SqlException.position(position)
                    .put("unsupported column type ")
                    .put(ColumnType.nameOf(columnType));
        };
    }

    /**
     * Does for a SHOW statement what {@code checkAndCreateFunction} does for a function that
     * declares the same {@link SqlExecutionRequirements}, e.g. a statement that lists objects or
     * reads their metadata declares {@link SqlExecutionRequirements#DISCLOSES_OBJECTS}: checks the
     * statement when the compile stores its result in a materialized or live view, and records it for
     * the checks that run after the optimiser. The compiler creates the cursor of a SHOW statement
     * directly, not through a function factory, so it reports the statement here, before it creates
     * the cursor. Ordinary-view PIVOT IN subqueries also check their requirements here: they run
     * while deriving metadata, including during detached recompilation.
     *
     * @param position         the position of the statement in the compiled SQL
     * @param statement        the statement, e.g. SHOW TABLES
     * @param requirements     the requirements of the statement, see {@link SqlExecutionRequirements}
     * @param executionContext the context of the compile
     * @throws SqlException when a stored view cannot use the statement in this position
     */
    public void addStatementRequirements(
            int position,
            CharSequence statement,
            int requirements,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int requirementPosition = executionRequirementPosition > -1 ? executionRequirementPosition : position;
        final SqlExecutionContext.TableFunctionView view = executionContext.getTableFunctionView();
        if (executionContext.isViewMetadataSubquery()) {
            checkViewMetadataSubquery(requirements, requirementPosition, statement, true);
        }
        if (!executionContext.allowNonDeterministicFunctions()) {
            SqlExecutionRequirements.checkStoredView(
                    requirements,
                    requirementPosition,
                    statement,
                    true,
                    view,
                    executionContext
            );
        }
        executionRequirements.add(requirements, requirementPosition, statement, true, view);
    }

    @Override
    public void clear() {
        this.executionRequirements.clear();
        this.executionRequirementPosition = -1;
        this.deferredViewMetadataRequirements = null;
        this.positionStack.clear();
        this.functionStack.clear();
        this.nodeFlagsStack.clear();
        this.lastFunctionFactorySignature = null;
        this.sqlExecutionContext = null;
        this.borrowedSubQueryFactories = null;
        this.cursorFunctionInstantiated = false;
        this.hasRuntimeConst = false;
        this.hasThrowingConversion = false;
        this.hasVarSizeArgument = false;
        this.isLastFunctionNonThrowing = false;
        this.isNonThrowing = false;
        this.isTrackingNonThrowing = false;
        this.isTrackingVarSizeArgument = false;
    }

    /**
     * Signature of the factory that produced the most recent top-level parsed
     * function. Consumed immediately by the SQL code generator for checkpoint
     * identity, so the selected overload is not inferred from a runtime class.
     */
    public String getLastFunctionFactorySignature() {
        return lastFunctionFactorySignature;
    }

    /**
     * Reports whether the most recent {@link #parseFunction} call bound any node through an
     * implicit conversion or explicit cast that can throw {@code ImplicitCastException} at runtime
     * (for example widening {@code CHAR}/{@code STRING}/{@code VARCHAR}/{@code SYMBOL} to a
     * numeric, temporal, {@code IPv4}, or {@code LONG256} operand, widening {@code TIMESTAMP} to
     * {@code TIMESTAMP_NS}, or casting into/out of {@code DECIMAL}).
     */
    boolean hasThrowingConversion() {
        return hasThrowingConversion;
    }

    @Nullable IdentityHashMap<IQueryModel, RecordCursorFactory> setBorrowedSubQueryFactories(
            @Nullable IdentityHashMap<IQueryModel, RecordCursorFactory> borrowedSubQueryFactories
    ) {
        final IdentityHashMap<IQueryModel, RecordCursorFactory> prev = this.borrowedSubQueryFactories;
        this.borrowedSubQueryFactories = borrowedSubQueryFactories;
        return prev;
    }

    public Function createBindVariable(SqlExecutionContext sqlExecutionContext, int position, CharSequence name, int expressionType) throws SqlException {
        this.sqlExecutionContext = sqlExecutionContext;
        if (name != null) {
            if (!name.isEmpty()) {
                if (expressionType != ExpressionNode.BIND_VARIABLE) {
                    return StrConstant.newUnquotedInstance(name);
                }
                return switch (name.charAt(0)) {
                    case ':' -> createNamedParameter(position, name);
                    case '$' -> parseIndexedParameter(position, name);
                    default -> StrConstant.newUnquotedInstance(name);
                };
            } else return StrConstant.EMPTY;
        }
        return NullConstant.NULL;
    }

    public Function createImplicitCast(int position, Function function, int toType) throws SqlException {
        final Function cast = createImplicitCastOrNull(position, function, toType);
        if (cast != null && cast.isConstant()) {
            Function constant = functionToConstant(cast);
            // incoming function is now converted to a constant and can be closed here
            // since the returning constant will not use the function as underlying arg
            function.close();
            return constant;
        }
        // Do not close incoming function if cast is not a constant
        // it will be used inside the cast as an argument
        return cast;
    }

    public boolean findNoArgFunction(ExpressionNode node) {
        final ObjList<FunctionFactoryDescriptor> overload = functionFactoryCache.getOverloadList(node.token);
        if (overload != null) {
            for (int i = 0, n = overload.size(); i < n; i++) {
                if (overload.getQuick(i).getSigArgCount() == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    public SqlExecutionRequirements getExecutionRequirements() {
        return executionRequirements;
    }

    public FunctionFactoryCache getFunctionFactoryCache() {
        return functionFactoryCache;
    }

    /**
     * Whether the most recent {@link #parseFunctionTrackingVarSizeArgument} call parsed a
     * non-boolean-operation node that took as an argument a variable-size value computed from a
     * column. Resets to {@code false} on every {@link #parseFunction} call, failed parse, or
     * {@link #clear()}.
     */
    public boolean hasVarSizeArgument() {
        return hasVarSizeArgument;
    }

    /**
     * Whether a function factory has produced a CURSOR-typed function since the last
     * {@link #resetCursorFunctionInstantiated()}. The flag is raised on the <em>instantiated</em>
     * function rather than on the factory or the name, because the same name can be either: the
     * {@code sleep} factory yields a cursor in one signature and a plain boolean in another, and only
     * the boolean one is legal in a WAL {@code UPDATE}. It is also raised wherever the function
     * stands - a FROM source, a projected column or a predicate operand all reach
     * {@code checkAndCreateFunction} - which is what makes the WAL {@code UPDATE} check that reads it
     * position-independent.
     * <p>
     * A sub-query written as {@code (SELECT ...)} does not raise it: that is an
     * {@link ExpressionNode#QUERY} node, not a factory call, and the tables it names are visible in
     * the model tree and checked there.
     *
     * @see SqlCompilerImpl#generateUpdate
     * @see #markCursorFunctionInstantiated()
     */
    public boolean isCursorFunctionInstantiated() {
        return cursorFunctionInstantiated;
    }

    /**
     * Raises the same flag {@link #isCursorFunctionInstantiated()} reports for a cursor the compiler
     * builds without going through a function factory. {@code SHOW} is the case that exists:
     * {@code SqlOptimiser#parseFunctionAndEnumerateColumns} constructs the factory for it directly
     * and hands it to {@code IQueryModel#setTableNameFunction}, so nothing here would ever see it.
     * The invariant the flag stands for is "the compiler materialised a cursor for this statement",
     * not "a function factory was called", and this keeps the two construction paths on the same
     * side of it.
     */
    public void markCursorFunctionInstantiated() {
        cursorFunctionInstantiated = true;
    }

    /**
     * Creates function instance. When node type is {@link ExpressionNode#LITERAL} a column or parameter
     * function is returned. We will be using the supplied {@link #metadata} to resolve type of column. When node token
     * begins with ':' parameter is looked up from the supplied bindVariableService.
     * <p>
     * When node type is {@link ExpressionNode#CONSTANT} a constant function is returned. Type of constant is
     * inferred from value of node token.
     * <p>
     * When node type is {@link ExpressionNode#QUERY} a cursor function is returned. Cursor function can be wrapping
     * stateful instance of {@link RecordCursorFactory} that has to be closed when disposed of.
     * Such instances are added to the supplied list of {@link java.io.Closeable} items.
     * <p>
     * For any other node type a function instance is created using {@link FunctionFactory}
     *
     * @param node             expression node
     * @param metadata         metadata for resolving types of columns.
     * @param executionContext for resolving parameters, which are ':' prefixed literals and creating cursors
     * @return function instance
     * @throws SqlException when function cannot be created. Can be one of list but not limited to
     *                      <ul>
     *                      <li>column not found</li>
     *                      <li>parameter not found</li>
     *                      <li>unknown function name</li>
     *                      <li>function argument mismatch</li>
     *                      <li>sql compilation errors in case of lambda</li>
     *                      </ul>
     */
    public Function parseFunction(
            ExpressionNode node,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return parseFunction(node, metadata, executionContext, false, false);
    }

    /**
     * Parses {@code node} identically to {@link #parseFunction(ExpressionNode, RecordMetadata, SqlExecutionContext)}
     * while recording in a single pass whether any non-boolean operation takes as an argument a
     * variable-size value computed from a column, readable via {@link #hasVarSizeArgument()}.
     */
    public Function parseFunctionTrackingVarSizeArgument(
            ExpressionNode node,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return parseFunction(node, metadata, executionContext, true, false);
    }

    public void resetCursorFunctionInstantiated() {
        cursorFunctionInstantiated = false;
    }

    public void setSqlCodeGenerator(SqlCodeGenerator sqlCodeGenerator) {
        this.sqlCodeGenerator = sqlCodeGenerator;
    }

    @Override
    public void visit(ExpressionNode node) throws SqlException {
        int argCount = node.paramCount;
        if (argCount == 0) {
            switch (node.type) {
                case ExpressionNode.LITERAL:
                    functionStack.push(createColumn(node.position, node.token, metadata));
                    break;
                case ExpressionNode.BIND_VARIABLE:
                    hasRuntimeConst = true;
                    final Function bindVar = createBindVariable0(node.position, node.token);
                    if (isTrackingNonThrowing && ColumnType.isArray(bindVar.getType())) {
                        isNonThrowing = false;
                    }
                    functionStack.push(bindVar);
                    break;
                case ExpressionNode.MEMBER_ACCESS:
                    functionStack.push(new StrConstant(node.token));
                    break;
                case ExpressionNode.CONSTANT:
                    functionStack.push(createConstant(node.position, node.token));
                    break;
                case ExpressionNode.QUERY:
                    functionStack.push(createCursorFunction(node));
                    // Scalar subqueries may be wrapped in BooleanSubQueryFunction (runtime constant).
                    hasRuntimeConst = true;
                    isNonThrowing = false;
                    break;
                default:
                    // lookup zero arg function from symbol table
                    final Function zeroArgFunc = createFunction(node, null, null);
                    if (!hasRuntimeConst && zeroArgFunc != null && zeroArgFunc.isRuntimeConstant()) {
                        hasRuntimeConst = true;
                    }
                    functionStack.push(zeroArgFunc);
                    break;
            }
            if (isTrackingVarSizeArgument) {
                nodeFlagsStack.push(node.type == ExpressionNode.LITERAL ? NODE_FLAG_HAS_COLUMN : 0);
            }
        } else {
            mutableArgs.clear();
            mutableArgs.setPos(argCount);
            mutableArgPositions.clear();
            mutableArgPositions.setPos(argCount);
            boolean allArgsConst = true;
            final boolean isBooleanOp = isTrackingVarSizeArgument && HashJoinGroupByCandidate.isBooleanOperation(node);
            int nodeFlags = 0;
            for (int n = 0; n < argCount; n++) {
                Function arg = functionStack.poll();
                final int pos = positionStack.pop();
                if (isTrackingVarSizeArgument) {
                    final int childFlags = nodeFlagsStack.pop();
                    nodeFlags |= childFlags & (NODE_FLAG_HAS_COLUMN | NODE_FLAG_HAS_VAR_SIZE_ARG);
                    if (!isBooleanOp && (childFlags & NODE_FLAG_VAR_SIZE_CANDIDATE) != 0) {
                        nodeFlags |= NODE_FLAG_HAS_VAR_SIZE_ARG;
                    }
                }

                try {
                    if (arg != null && arg.isConstant()) {
                        if (arg.extendedOps() == null && !(arg instanceof TypeConstant)) {
                            arg = functionToConstant(arg);
                        }
                    } else {
                        allArgsConst = false;
                    }
                } catch (Throwable th) {
                    // these args were already popped from functionStack.
                    // Best-effort cleanup: fold any close() failure into th as suppressed instead
                    // of masking it, and keep closing later args even if one close() throws.
                    Misc.freeObjList(mutableArgs, th);
                    throw th;
                }

                mutableArgs.setQuick(n, arg);
                mutableArgPositions.setQuick(n, pos);

                if (arg instanceof GroupByFunction) {
                    final SqlException ex = SqlException.position(pos).put("Aggregate function cannot be passed as an argument");
                    Misc.freeObjList(mutableArgs, ex);
                    throw ex;
                }
            }
            if (hasRuntimeConst) {
                RuntimeConstFunction.foldBoundaryArgs(mutableArgs, argCount);
            }
            final Function fn = createFunction(node, mutableArgs, mutableArgPositions);
            if (!hasRuntimeConst
                    && fn != null
                    && (allArgsConst || !RuntimeConstFunction.isComposite(fn))
                    && fn.isRuntimeConstant()) {
                hasRuntimeConst = true;
            }
            functionStack.push(fn);
            if (isTrackingVarSizeArgument) {
                assert node.type != ExpressionNode.LITERAL;
                if (!isBooleanOp && fn != null && (nodeFlags & NODE_FLAG_HAS_COLUMN) != 0 && ColumnType.isVarSize(fn.getType())) {
                    nodeFlags |= NODE_FLAG_VAR_SIZE_CANDIDATE;
                }
                nodeFlagsStack.push(nodeFlags);
            }
        }
        positionStack.push(node.position);
    }

    static boolean isFixedWidthIntOrLongType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
            default -> false;
        };
    }

    static boolean isFixedWidthNumericType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                 ColumnType.FLOAT, ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    /**
     * Makes the functions and SHOW statements created from now on record their requirements in the given
     * requirements when a PIVOT IN subquery that derives an ordinary view's metadata may not use them, see
     * {@link SqlExecutionRequirements#checkViewMetadataSubquery(int, int, CharSequence, boolean)}, instead of
     * rejecting them. Pass null to reject them again. The optimiser defers the check this way for the cursor
     * factories of a sub-query nested in such a subquery, which runs only if the subquery's plan keeps it.
     * Returns the requirements to pass back once the deferral ends.
     */
    @Nullable SqlExecutionRequirements deferViewMetadataChecks(@Nullable SqlExecutionRequirements requirements) {
        final SqlExecutionRequirements previousRequirements = deferredViewMetadataRequirements;
        deferredViewMetadataRequirements = requirements;
        return previousRequirements;
    }

    /**
     * Makes the functions created from now on report their execution requirements at the given
     * position, the name of a view in the compiled SQL, while they are created from the definition
     * of that view. The outermost view keeps its position for the views nested in it. Returns the
     * position to pass to {@link #restoreExecutionRequirementPosition(int)}.
     */
    int enterExecutionRequirementPosition(int position) {
        final int previousPosition = executionRequirementPosition;
        if (previousPosition < 0) {
            executionRequirementPosition = position;
        }
        return previousPosition;
    }

    /**
     * Returns the position the functions created now report their execution requirements at, or -1 when
     * each reports its own, see {@link #enterExecutionRequirementPosition(int)}.
     */
    int getExecutionRequirementPosition() {
        return executionRequirementPosition;
    }

    /**
     * Reports whether the most recent {@link #parseFunctionTrackNonThrowing} call proved that its
     * function tree cannot throw runtime conversion or domain errors ({@code ImplicitCastException},
     * non-critical {@code CairoException}, etc.).
     * Fail-closed: unrecognized functions, casts, conversions, subqueries, array operations, and
     * untracked {@link #parseFunction} calls return {@code false}.
     */
    boolean isLastFunctionNonThrowing() {
        return isLastFunctionNonThrowing;
    }

    Function parseFunctionTrackNonThrowing(
            ExpressionNode node,
            RecordMetadata metadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        return parseFunction(node, metadata, executionContext, false, true);
    }

    void restoreExecutionRequirementPosition(int position) {
        executionRequirementPosition = position;
    }

    private static int countWindowOverloads(ObjList<FunctionFactoryDescriptor> overload) {
        int count = 0;
        for (int i = 0, n = overload.size(); i < n; i++) {
            if (overload.getQuick(i).getFactory().isWindow()) {
                count++;
            }
        }
        return count;
    }

    private static void handleExpectedAndActual(@Transient IntList argPositions, SqlException ex, int i, int expectedType, int actualType) {
        ex.put(" expected: ").put(ColumnType.nameOf(expectedType));
        if (expectedType == actualType) {
            ex.put(" constant");
        }
        ex.put(", actual: ").put(ColumnType.nameOf(actualType));
        ex.setPosition(argPositions.getQuick(i));
    }

    private static SqlException invalidArgument(
            ExpressionNode node,
            @Nullable ObjList<Function> args,
            @Transient IntList argPositions,
            FunctionFactoryDescriptor descriptor
    ) {
        SqlException ex = SqlException.position(node.position);
        if (descriptor != null) {
            if (args != null) {
                if (args.size() != descriptor.getSigArgCount()) {
                    ex.put("wrong number of arguments for function `").put(node.token)
                            .put("`; expected: ").put(descriptor.getSigArgCount())
                            .put(", provided: ").put(args.size());
                } else if (args.size() == 2) {
                    // Binary operator; we have overloads we could not use because argument types
                    // do not match somewhere. Throw type-specific exception, pointing out expression,
                    // which type does not match the operator's descriptor.
                    // This is typically works for boolean operators, such as "and" and "or" when
                    // their arguments are not boolean.
                    ex.put("expression type mismatch,");
                    for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                        final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                        final int expectedType = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        final int actualType = args.getQuick(i).getType();
                        final boolean expectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final boolean actualConstant = args.getQuick(i).isConstant();

                        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
                            // we expect arg to be a compatible array
                            if (ColumnType.isArray(actualType) && expectedType == ColumnType.decodeArrayElementType(actualType) && (!expectedConstant || actualConstant)) {
                                continue;
                            }
                            ex.put(" expected: ").put(ColumnType.nameOf(expectedType)).put("[]");
                            if (ColumnType.isArray(actualType) && expectedType == ColumnType.decodeArrayElementType(actualType)) {
                                ex.put(" constant");
                            }
                            ex.put(", actual: ").put(ColumnType.nameOf(actualType));
                            ex.setPosition(argPositions.getQuick(i));
                            break;
                        } else {
                            if (expectedType != actualType || (expectedConstant && !actualConstant)) {
                                handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                                break;
                            }
                        }
                    }
                } else {
                    ex.put("argument type mismatch for function `").put(node.token).put('`');
                    for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                        final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                        final int expectedType = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        final boolean expectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final int actualType = args.getQuick(i).getType();
                        final boolean actualConstant = args.getQuick(i).isConstant();

                        if (expectedType != actualType || (expectedConstant && !actualConstant)) {
                            ex.put(" at #").put(i + 1);
                            handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                        }
                    }
                }
                Misc.freeObjList(args, ex);
                return ex;
            }

            ex.put("function `");
            ex.put(node.token);
            ex.put("` requires arguments: ");
            ex.put(node.token);
            ex.put('(');
            for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                if (i > 0) {
                    ex.put(", ");
                }
                final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                ex.put(ColumnType.nameOf(FunctionFactoryDescriptor.toTypeTag(typeWithFlags)));
                if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
                    ex.put("[]");
                }
                if (FunctionFactoryDescriptor.isConstant(typeWithFlags)) {
                    ex.put(" constant");
                }
            }
            ex.put(')');
            return ex;
        }

        OperatorExpression op = OperatorExpression.getRegistry().getOperatorDefinition(node.token);
        if (op == null) {
            // function, not an operator, is not found
            if (args != null) {
                ex.put("there is no matching function `").put(node.token).put("` with the argument types: (");
                for (int i = 0, n = args.size(); i < n; i++) {
                    if (i > 0) {
                        ex.put(", ");
                    }
                    putArgType(args, i, ex);
                }
                ex.put(')');
            } else {
                ex.put("function `").put(node.token).put("` requires arguments");
            }
            Misc.freeObjList(args, ex);
            return ex;
        }

        if (args != null && args.size() == 2) {
            // binary operator not found
            // function, not an operator, is not found
            ex.put("there is no matching operator `").put(node.token).put("` with the argument types: ");
            putArgType(args, 0, ex);
            ex.put(' ');
            ex.put(node.token);
            ex.put(' ');
            putArgType(args, 1, ex);
            Misc.freeObjList(args, ex);
            return ex;
        }

        assert args != null;

        // Unary operator with the specific argument types not found.
        // function, not an operator, is not found
        ex.put("there is no matching operator `").put(node.token).put("` with the argument type: ");
        putArgType(args, 0, ex);
        Misc.freeObjList(args, ex);
        return ex;
    }

    private static SqlException invalidFunction(ExpressionNode node, ObjList<Function> args) {
        if (isUnnestKeyword(node.token)) {
            final SqlException ex = SqlException.position(node.position)
                    .put("UNNEST cannot be used as an expression; use it in the FROM clause");
            Misc.freeObjList(args, ex);
            return ex;
        }
        SqlException ex = SqlException.position(node.position);
        ex.put("unknown function name");
        ex.put(": ");
        ex.put(node.token);
        ex.put('(');
        if (args != null) {
            for (int i = 0, n = args.size(); i < n; i++) {
                if (i > 0) {
                    ex.put(',');
                }
                ex.put(ColumnType.nameOf(args.getQuick(i).getType()));
            }
        }
        ex.put(')');
        Misc.freeObjList(args, ex);
        return ex;
    }

    private static boolean isConstPatternMatchArgs(Function value, Function pattern) {
        final int valType = value.getType();
        final int patType = pattern.getType();
        return ColumnType.isSymbolOrStringOrVarchar(valType)
                && pattern.isConstant()
                && (ColumnType.isSymbolOrStringOrVarchar(patType) || ColumnType.isChar(patType));
    }

    private static boolean isFixedWidthIntType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT -> true;
            default -> false;
        };
    }

    private static boolean isNonThrowingBetweenArgs(Function a0, Function a1, Function a2) {
        final int t0 = a0.getType();
        final int t1 = a1.getType();
        final int t2 = a2.getType();
        if (isFixedWidthIntOrLongType(t0) && isFixedWidthIntOrLongType(t1) && isFixedWidthIntOrLongType(t2)) {
            return true;
        }
        return (ColumnType.isTimestamp(t0) || t0 == ColumnType.DATE) && t1 == t0 && t2 == t0;
    }

    private static boolean isNonThrowingCall(CharSequence token, ObjList<Function> args, int argCount, boolean isCast) {
        if (token == null || token.isEmpty() || argCount <= 0) {
            return false;
        }
        if (isCast) {
            if (argCount != 2) {
                return false;
            }
            final int fromType = args.getQuick(0).getType();
            final int toType = args.getQuick(1).getType();
            if (ColumnType.isSymbolOrStringOrVarchar(fromType)) {
                return isFixedWidthNumericType(toType)
                        || toType == ColumnType.BOOLEAN
                        || toType == ColumnType.STRING
                        || toType == ColumnType.VARCHAR;
            }
            if (ColumnType.isChar(fromType)) {
                return toType == ColumnType.STRING || toType == ColumnType.VARCHAR;
            }
            if (isFixedWidthNumericType(fromType)) {
                return isFixedWidthNumericType(toType)
                        || toType == ColumnType.STRING
                        || toType == ColumnType.VARCHAR;
            }
            if (fromType == ColumnType.BOOLEAN || fromType == ColumnType.UUID || fromType == ColumnType.IPv4) {
                return toType == ColumnType.STRING || toType == ColumnType.VARCHAR;
            }
            return false;
        }
        if (argCount == 2) {
            final Function a0 = args.getQuick(0);
            final Function a1 = args.getQuick(1);
            final int t0 = a0.getType();
            final int t1 = a1.getType();
            final int len = token.length();
            if (len == 1) {
                return switch (token.charAt(0)) {
                    case '=' -> isNonThrowingEqualityPair(a0, a1);
                    case '<', '>' -> isNonThrowingComparisonPair(a0, a1);
                    case '+' -> (isFixedWidthNumericType(t0) && isFixedWidthNumericType(t1))
                            || (ColumnType.isTimestamp(t0) && isFixedWidthIntOrLongType(t1));
                    case '-' -> (isFixedWidthNumericType(t0) && isFixedWidthNumericType(t1))
                            || (ColumnType.isTimestamp(t0) && (isFixedWidthIntOrLongType(t1) || t1 == t0));
                    case '*', '/', '%' -> isFixedWidthNumericType(t0) && isFixedWidthNumericType(t1);
                    case '~' -> isConstPatternMatchArgs(a0, a1);
                    default -> false;
                };
            }
            if (len == 2) {
                final char c0 = token.charAt(0);
                final char c1 = token.charAt(1);
                if ((c0 == '!' && c1 == '=') || (c0 == '<' && c1 == '>')) {
                    return isNonThrowingEqualityPair(a0, a1);
                }
                if ((c0 == '<' || c0 == '>') && c1 == '=') {
                    return isNonThrowingComparisonPair(a0, a1);
                }
                if (c0 == '!' && c1 == '~') {
                    return isConstPatternMatchArgs(a0, a1);
                }
                if (c0 == '<' && c1 == '<') {
                    return t0 == ColumnType.IPv4
                            && a1.isConstant()
                            && (ColumnType.isString(t1) || ColumnType.isVarchar(t1));
                }
                if (c0 == '>' && c1 == '>') {
                    return t1 == ColumnType.IPv4
                            && a0.isConstant()
                            && (ColumnType.isString(t0) || ColumnType.isVarchar(t0));
                }
                if (SqlKeywords.isOrKeyword(token)) {
                    return ColumnType.isBoolean(t0) && ColumnType.isBoolean(t1);
                }
                if (SqlKeywords.isInKeyword(token)) {
                    return isNonThrowingInArgs(args, argCount);
                }
                return false;
            }
            if (SqlKeywords.isAndKeyword(token)) {
                return ColumnType.isBoolean(t0) && ColumnType.isBoolean(t1);
            }
            if (SqlKeywords.isLikeKeyword(token) || Chars.equalsIgnoreCase(token, "ilike")) {
                return isConstPatternMatchArgs(a0, a1);
            }
            if (SqlKeywords.isConcatKeyword(token)) {
                return true;
            }
            if (Chars.equalsIgnoreCase(token, "date_trunc")) {
                return a0.isConstant() && ColumnType.isString(t0) && ColumnType.isTimestamp(t1);
            }
            if (ColumnType.isSymbolOrStringOrVarchar(t0)) {
                if (Chars.equalsIgnoreCase(token, "strpos")) {
                    return ColumnType.isSymbolOrStringOrVarchar(t1) || ColumnType.isChar(t1);
                }
                if (Chars.equalsIgnoreCase(token, "position") || Chars.equalsIgnoreCase(token, "starts_with")) {
                    return ColumnType.isSymbolOrStringOrVarchar(t1) || (a1.isConstant() && ColumnType.isChar(t1));
                }
                if (Chars.equalsIgnoreCase(token, "left") || Chars.equalsIgnoreCase(token, "right")) {
                    return isFixedWidthIntType(t1);
                }
                if (Chars.equalsIgnoreCase(token, "to_timestamp") || Chars.equalsIgnoreCase(token, "to_timestamp_ns")) {
                    return a1.isConstant() && ColumnType.isString(t1);
                }
            }
            return false;
        }
        if (argCount == 1) {
            final int t0 = args.getQuick(0).getType();
            if (SqlKeywords.isNotKeyword(token)) {
                return ColumnType.isBoolean(t0);
            }
            if (token.length() == 1 && token.charAt(0) == '-') {
                return isFixedWidthNumericType(t0);
            }
            if (SqlKeywords.isConcatKeyword(token)) {
                return true;
            }
            if (isFixedWidthNumericType(t0)) {
                return NON_THROWING_UNARY_NUMERIC_FUNCS.contains(token);
            }
            if (ColumnType.isTimestamp(t0) || t0 == ColumnType.DATE) {
                return NON_THROWING_UNARY_DATE_FUNCS.contains(token);
            }
            if (ColumnType.isSymbolOrStringOrVarchar(t0)) {
                return NON_THROWING_UNARY_STR_FUNCS.contains(token);
            }
            if (t0 == ColumnType.BINARY) {
                return NON_THROWING_UNARY_BINARY_FUNCS.contains(token);
            }
            return false;
        }
        if (SqlKeywords.isConcatKeyword(token)) {
            return true;
        }
        if (SqlKeywords.isInKeyword(token)) {
            return isNonThrowingInArgs(args, argCount);
        }
        if (argCount == 3) {
            if (SqlKeywords.isBetweenKeyword(token)) {
                return isNonThrowingBetweenArgs(args.getQuick(0), args.getQuick(1), args.getQuick(2));
            }
            if (Chars.equalsIgnoreCase(token, "substring")) {
                final Function a0 = args.getQuick(0);
                final Function a1 = args.getQuick(1);
                final Function a2 = args.getQuick(2);
                // Dynamic length can throw CairoException on negative values; SubStringFunctionFactory validates
                // constant length at compile time.
                return ColumnType.isSymbolOrStringOrVarchar(a0.getType())
                        && isFixedWidthIntType(a1.getType())
                        && a2.isConstant()
                        && isFixedWidthIntType(a2.getType());
            }
            if (Chars.equalsIgnoreCase(token, "dateadd")) {
                final Function a0 = args.getQuick(0);
                final Function a1 = args.getQuick(1);
                final Function a2 = args.getQuick(2);
                // TimestampAddFunctionFactory validates constant period at compile time. Exclude 'M'
                // because Micros.addMonths()/Nanos.addMonths() can overflow int month arithmetic and
                // index out of bounds in DAYS_PER_MONTH on extreme strides.
                return a0.isConstant()
                        && ColumnType.isChar(a0.getType())
                        && a0.getChar(null) != 'M'
                        && isFixedWidthIntType(a1.getType())
                        && ColumnType.isTimestamp(a2.getType());
            }
        }
        return false;
    }

    private static boolean isNonThrowingComparisonPair(Function a0, Function a1) {
        final int t0 = a0.getType();
        final int t1 = a1.getType();
        if (isFixedWidthNumericType(t0) && isFixedWidthNumericType(t1)) {
            return true;
        }
        if (ColumnType.isSymbolOrStringOrVarchar(t0)) {
            return ColumnType.isSymbolOrStringOrVarchar(t1) || (a1.isConstant() && ColumnType.isChar(t1));
        }
        if (ColumnType.isSymbolOrStringOrVarchar(t1)) {
            return a0.isConstant() && ColumnType.isChar(t0);
        }
        if (ColumnType.isDecimal(t0) && ColumnType.isDecimal(t1)) {
            return true;
        }
        if (t0 != t1) {
            return false;
        }
        return ColumnType.isTimestamp(t0)
                || t0 == ColumnType.DATE
                || t0 == ColumnType.BOOLEAN
                || t0 == ColumnType.CHAR
                || t0 == ColumnType.UUID
                || t0 == ColumnType.IPv4
                || t0 == ColumnType.LONG256
                || ColumnType.isGeoHash(t0);
    }

    private static boolean isNonThrowingEqualityPair(Function a0, Function a1) {
        if (a0.isNullConstant() || a1.isNullConstant() || isNonThrowingComparisonPair(a0, a1)) {
            return true;
        }
        final int t0 = a0.getType();
        final int t1 = a1.getType();
        // EqUuidStrFunctionFactory and EqIPv4StrFunctionFactory parse a constant STRING at compile time.
        return ((t0 == ColumnType.UUID || t0 == ColumnType.IPv4) && a1.isConstant() && ColumnType.isString(t1))
                || ((t1 == ColumnType.UUID || t1 == ColumnType.IPv4) && a0.isConstant() && ColumnType.isString(t0));
    }

    private static boolean isNonThrowingInArgs(ObjList<Function> args, int argCount) {
        final int lhsType = args.getQuick(0).getType();
        if (isFixedWidthNumericType(lhsType)) {
            for (int i = 1; i < argCount; i++) {
                final Function arg = args.getQuick(i);
                if (!arg.isNullConstant() && !isFixedWidthNumericType(arg.getType())) {
                    return false;
                }
            }
            return true;
        }
        if (ColumnType.isSymbolOrStringOrVarchar(lhsType)) {
            for (int i = 1; i < argCount; i++) {
                final Function arg = args.getQuick(i);
                final int t = arg.getType();
                if (!arg.isNullConstant()
                        && !ColumnType.isSymbolOrStringOrVarchar(t)
                        && !(arg.isConstant() && ColumnType.isChar(t))) {
                    return false;
                }
            }
            return true;
        }
        if (lhsType == ColumnType.UUID
                || lhsType == ColumnType.IPv4
                || lhsType == ColumnType.CHAR
                || ColumnType.isTimestamp(lhsType)
                || lhsType == ColumnType.DATE) {
            // InUuid/InIPv4/InChar/InTimestamp/InLong parse all-constant RHS lists at compile time.
            for (int i = 1; i < argCount; i++) {
                if (!args.getQuick(i).isConstant()) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    // STRING ordering reads NULL <= NULL as true, CHAR ordering never holds for NULL. A NULL CHAR
    // constant ordered against NULL or CHAR keeps the CHAR semantics that a CHAR column gets.
    private static boolean isNullCharOrderedAgainstNullOrChar(ExpressionNode node, ObjList<Function> args, int argIdx) {
        final CharSequence token = node.token;
        if (!Chars.equals(token, "<") && !Chars.equals(token, "<=") && !Chars.equals(token, ">") && !Chars.equals(token, ">=")) {
            return false;
        }
        if (args.getQuick(argIdx).getChar(null) != Numbers.CHAR_NULL) {
            return false;
        }
        final int otherType = args.getQuick(1 - argIdx).getType();
        return otherType == ColumnType.NULL || otherType == ColumnType.CHAR;
    }

    // The aggregates always compare keys, and a non-static symbol table may give one value several keys.
    private static boolean isSymbolCastElidable(CharSequence name, CastSymbolToStrFunctionFactory.Func cast) {
        if (SqlKeywords.isInKeyword(name) || Chars.equals(name, "<>all")) {
            return true;
        }
        return (Chars.equalsIgnoreCase(name, "count_distinct") || Chars.equalsIgnoreCase(name, "string_distinct_agg"))
                && ((SymbolFunction) cast.getArg()).isSymbolTableStatic();
    }

    private static boolean isThrowingExplicitCast(int fromType, int toType) {
        if (fromType == toType || fromType == ColumnType.NULL) {
            return false;
        }
        if (ColumnType.isChar(fromType)) {
            return !ColumnType.isChar(toType) && !ColumnType.isSymbolOrStringOrVarchar(toType);
        }
        if (ColumnType.isDecimal(fromType) || ColumnType.isDecimal(toType)) {
            return true;
        }
        return ColumnType.isTimestampMicro(fromType) && ColumnType.isTimestampNano(toType);
    }

    private static boolean isThrowingImplicitArgConversion(int argType, short sigArgTypeTag, boolean isConstant) {
        final short argTypeTag = ColumnType.tagOf(argType);
        if (argTypeTag == ColumnType.CHAR) {
            return sigArgTypeTag != ColumnType.STRING
                    && sigArgTypeTag != ColumnType.VARCHAR
                    && sigArgTypeTag != ColumnType.SYMBOL
                    && sigArgTypeTag != ColumnType.CHAR;
        }
        if (ColumnType.isSymbolOrStringOrVarchar(argType)) {
            return switch (sigArgTypeTag) {
                case ColumnType.TIMESTAMP, ColumnType.DATE -> !isConstant;
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG,
                     ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.DECIMAL,
                     ColumnType.IPv4, ColumnType.LONG256, ColumnType.UUID,
                     ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                     ColumnType.GEOLONG, ColumnType.GEOHASH, ColumnType.CHAR -> true;
                default -> false;
            };
        }
        return false;
    }

    private static long parseDate(CharSequence str, int position) throws SqlException {
        try {
            return MillisTimestampDriver.floor(str);
        } catch (NumericException e) {
            throw SqlException.invalidDate(str, position);
        }
    }

    private static void putArgType(ObjList<Function> args, int i, SqlException ex) {
        Function arg = args.getQuick(i);
        ex.put(ColumnType.nameOf(arg.getType()));
    }

    /**
     * Puts the converted argument in place of the original one. A conversion that produces a
     * constant keeps nothing of the original, so this method closes the original.
     */
    private static void setConvertedArg(ObjList<Function> args, int index, Function original, Function converted) {
        args.setQuick(index, converted);
        if (converted != original && converted instanceof ConstantFunction) {
            Misc.free(original);
        }
    }

    private Function checkAndCreateFunction(
            FunctionFactory factory,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            @Transient ExpressionNode node,
            CairoConfiguration configuration
    ) throws SqlException {
        final int position = node.position;
        final int factoryExecutionRequirements = factory.getExecutionRequirements();
        // A function written in a view surfaces its requirements at the name of the view in the
        // compiled SQL, see enterExecutionRequirementPosition(). Its own position points into the
        // definition of the view.
        final int requirementPosition = executionRequirementPosition > -1 ? executionRequirementPosition : position;
        final SqlExecutionContext.TableFunctionView view = sqlExecutionContext.getTableFunctionView();
        if (factoryExecutionRequirements != SqlExecutionRequirements.NONE) {
            // Check before creating the function, a rejected one must not run at all. A PIVOT IN subquery that
            // derives an ordinary view's metadata rejects administrative functions, and a compile that stores
            // what the function returns in a materialized or live view, at CREATE or at refresh, rejects
            // administrative and catalogue functions alike.
            try {
                if (sqlExecutionContext.isViewMetadataSubquery()) {
                    checkViewMetadataSubquery(factoryExecutionRequirements, requirementPosition, node.token, false);
                }
                if (!sqlExecutionContext.allowNonDeterministicFunctions()) {
                    SqlExecutionRequirements.checkStoredView(
                            factoryExecutionRequirements,
                            requirementPosition,
                            node.token,
                            false,
                            view,
                            sqlExecutionContext
                    );
                }
            } catch (Throwable th) {
                Misc.freeObjList(args, th);
                throw th;
            }
        }

        Function function;
        try {
            // Name only: the node prints its whole subtree, and every call in a nested
            // expression logs, so the log would grow with the square of the expression.
            LOG.debug().$("call ").$safe(node.token)
                    .$(" -> ").$safe(factory.getSignature())
                    .$("[factory=").$(factory)
                    .I$();
            function = factory.newInstance(position, args, argPositions, configuration, sqlExecutionContext);
        } catch (SqlException | ImplicitCastException e) {
            // Best-effort cleanup: keep closing args even if one close() throws, and fold any
            // close failure into the original error as suppressed instead of masking it.
            Misc.freeObjList(args, e);
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && ce.isAuthorizationError()) {
                // A factory that authorizes the caller, e.g. a table-name function in a view the caller
                // may see but not read, failed the caller, not itself: keep the authorization error, which
                // the protocols report as such, and do not log it as an internal error.
                Misc.freeObjList(args, ce);
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            final SqlException ex = SqlException.position(position).put("exception in function factory: ").put(e.getMessage());
            Misc.freeObjList(args, ex);
            throw ex;
        }

        if (function == null) {
            LOG.error().$("NULL function")
                    .$(" [signature=").$safe(factory.getSignature())
                    .$(", class=").$safe(factory.getClass().getName())
                    .I$();
            final SqlException ex = SqlException.position(position).put("bad function factory (NULL), check log");
            Misc.freeObjList(args, ex);
            throw ex;
        } else if (!sqlExecutionContext.allowNonDeterministicFunctions() && function.isNonDeterministic()) {
            // The same guard is armed for both a materialized view and a live view
            // SELECT; name the kind actually being compiled so the reject reads right.
            final SqlException exception = SqlException.nonDeterministicColumn(
                    node.position,
                    node.token,
                    sqlExecutionContext.isLiveViewCompile() ? "live view" : "materialized view"
            );
            // Construction succeeded, so the function has taken ownership of args (see the args.clear()
            // below on the success path). Close the function itself - not just its argument list - so
            // any native resource it allocated beyond its arguments (e.g. an IN-value set) is released
            // instead of leaked. Closing the function also frees the args it owns, so do not free them
            // separately. Preserve the rejection exception if close() were to throw.
            if (args != null) {
                args.clear(); // newInstance() transferred argument ownership to function
            }
            Misc.free(function, exception);
            throw exception;
        }
        executionRequirements.add(factoryExecutionRequirements, requirementPosition, node.token, false, view);
        if (args != null) {
            args.clear(); // To enforce that args are not used after this point
        }
        if (ColumnType.isCursor(function.getType())) {
            cursorFunctionInstantiated = true;
        }
        lastFunctionFactorySignature = factory.getSignature();
        return function;
    }

    private void checkViewMetadataSubquery(
            int requirements,
            int position,
            CharSequence name,
            boolean isStatement
    ) throws SqlException {
        if (deferredViewMetadataRequirements != null) {
            deferredViewMetadataRequirements.add(requirements, position, name, isStatement, null);
        } else {
            SqlExecutionRequirements.checkViewMetadataSubquery(requirements, position, name, isStatement);
        }
    }

    private Function createBindVariable0(int position, CharSequence name) throws SqlException {
        if (name.charAt(0) != ':') {
            return parseIndexedParameter(position, name);
        }
        return createNamedParameter(position, name);
    }

    private Function createConstant(int position, final CharSequence tok) throws SqlException {
        final int len = tok.length();

        if (isNullKeyword(tok) || isNanKeyword(tok)) {
            return NullConstant.NULL;
        }

        if (Chars.isQuoted(tok)) {
            return switch (len) {
                case 3 -> // this is 'x' - char
                        CharConstant.newInstance(tok.charAt(1));
                case 2 -> // this is '' - char
                        StrConstant.EMPTY;
                default -> new StrConstant(tok);
            };
        }

        // special case E'str' - we treat it like normal string for now
        if (len > 2 && tok.charAt(0) == 'E' && tok.charAt(1) == '\'' && tok.charAt(len - 1) == '\'') {
            return new StrConstant(Chars.toString(tok, 2, len - 1));
        }

        if (SqlKeywords.isTrueKeyword(tok)) {
            return BooleanConstant.TRUE;
        }

        if (SqlKeywords.isFalseKeyword(tok)) {
            return BooleanConstant.FALSE;
        }

        try {
            return IntConstant.newInstance(Numbers.parseInt(tok));
        } catch (NumericException ignore) {
        }

        try {
            return LongConstant.newInstance(Numbers.parseLong(tok));
        } catch (NumericException ignore) {
        }

        try {
            return DoubleConstant.newInstance(Numbers.parseDouble(tok));
        } catch (NumericException ignore) {
        }

        try {
            return FloatConstant.newInstance(Numbers.parseFloat(tok));
        } catch (NumericException ignore) {
        }

        // type constant for 'CAST' operation
        final int columnType = ColumnType.typeOf(tok);
        final short columnTag = ColumnType.tagOf(columnType);
        if (
                (columnTag >= ColumnType.BOOLEAN && columnTag <= ColumnType.BINARY)
                        || columnTag == ColumnType.REGCLASS
                        || columnTag == ColumnType.REGPROCEDURE
                        || columnTag == ColumnType.ARRAY_STRING
                        || columnTag == ColumnType.UUID
                        || columnTag == ColumnType.IPv4
                        || columnTag == ColumnType.VARCHAR
                        || columnTag == ColumnType.INTERVAL
                        || columnTag == ColumnType.ARRAY
        ) {
            return Constants.getTypeConstant(columnType);
        }

        // geohash type constant

        if (startsWithGeoHashKeyword(tok)) {
            return GeoHashTypeConstant.getInstanceByPrecision(
                    GeoHashUtil.parseGeoHashBits(position, 7, tok));
        }

        if (len > 1 && tok.charAt(0) == '#') {
            ConstantFunction geoConstant = GeoHashUtil.parseGeoHashConstant(position, tok, len);
            if (geoConstant != null) {
                return geoConstant;
            }
        }

        //region decimal
        if (len >= DECIMAL_KEYWORD_LENGTH && startsWithDecimalKeyword(tok)) {
            return createDecimalTypeConstant(tok, len, position);
        }

        if (len > 1 && (tok.charAt(len - 1) | 32) == 'm') {
            return DecimalUtil.parseDecimalConstant(position, sqlExecutionContext, tok, -1, -1);
        }

        if (isNumericKeyword(tok)) {
            // We don't know the actual size of the decimal that will be sent,
            // we assume it's going to be enough but cannot be sure.
            return new DecimalTypeConstant(76, 38);
        }
        //endregion

        // long256
        if (Numbers.extractLong256(tok, long256Sink)) {
            return new Long256Constant(long256Sink); // values are copied from this sink
        }

        throw SqlException.position(position).put("invalid constant: ").put(tok);
    }

    private Function createCursorFunction(ExpressionNode node) throws SqlException {
        assert node.queryModel != null;
        final ScalarTimestampBoundHolder scalarBoundHolder = node.scalarBoundHolder;
        if (scalarBoundHolder != null) {
            // This sub-query was already compiled and evaluated once as a designated-timestamp
            // pruning bound (WhereClauseParser). Re-opening it here for the residual filter could
            // observe a different commit than the pruning open and drop qualifying rows, so read the
            // pruning bound's single frozen value instead.
            return new ScalarSubQueryBoundRefFunction(scalarBoundHolder);
        }
        if (borrowedSubQueryFactories != null) {
            final RecordCursorFactory borrowed = borrowedSubQueryFactories.get(node.queryModel);
            if (borrowed != null) {
                return CursorFunction.borrowed(borrowed, node.queryModel);
            }
        }
        final ScalarSubQueryCompileCache compileCache = node.scalarBoundCompileCache;
        if (compileCache != null) {
            // This sub-query was already compiled as a speculative pruning bound that was then
            // declined. Nothing froze its value - the bound was not provably stable - so reuse the
            // compiled function itself and evaluate it here, exactly as a fresh generation would,
            // instead of generating the identical sub-query a second time. An empty slot (a later
            // per-worker clone, or a parser that already released it) falls through and compiles.
            final Function reused = compileCache.take();
            if (reused != null) {
                return reused;
            }
        }
        // Make sure to override timestamp required flag from base query.
        sqlExecutionContext.pushTimestampRequiredFlag(false);
        boolean hasPushedWindowContext = false;
        final SqlExecutionContext.TableFunctionView previousView = sqlExecutionContext.getTableFunctionView();
        final IdentityHashMap<IQueryModel, RecordCursorFactory> prevBorrowed = borrowedSubQueryFactories;
        borrowedSubQueryFactories = null;
        try {
            // The sub-query reads table-name functions through the view it is written in, if any, see
            // ExpressionNode.tableFunctionView, whichever model the compile that reaches it belongs to.
            sqlExecutionContext.setTableFunctionView(node.tableFunctionView);
            if (!sqlExecutionContext.getWindowContext().isEmpty()) {
                // The inner SELECT must resolve its own aggregates and windows independently.
                // In particular, an inner window must not clear the outer function's OVER spec.
                sqlExecutionContext.pushWindowContext();
                hasPushedWindowContext = true;
            }
            final CursorFunction function = new CursorFunction(
                    sqlCodeGenerator.generate(node.queryModel, sqlExecutionContext),
                    node.queryModel
            );
            // Reject only sub-queries reading a source outside the database. Genuinely
            // non-deterministic functions (now(), sysdate(), rnd_*) inside the sub-query are already
            // rejected while the sub-query is generated, by the guard above, which names the offending
            // function. Do NOT consult isNonDeterministic() here: it is a fail-safe optimizer hint that
            // defaults to true, so 97 of 114 factories would make legal SQL illegal by accident.
            if (!sqlExecutionContext.allowNonDeterministicFunctions() && function.getRecordCursorFactory().usesExternalDataSource()) {
                final SqlException exception = SqlException.nonDeterministicColumn(
                        node.position,
                        "sub-query",
                        sqlExecutionContext.isLiveViewCompile() ? "live view" : "materialized view"
                );
                try {
                    function.close();
                } catch (Throwable cleanupFailure) {
                    exception.addSuppressed(cleanupFailure);
                }
                throw exception;
            }
            return function;
        } finally {
            borrowedSubQueryFactories = prevBorrowed;
            sqlExecutionContext.setTableFunctionView(previousView);
            if (hasPushedWindowContext) {
                sqlExecutionContext.popWindowContext();
            }
            sqlExecutionContext.popTimestampRequiredFlag();
        }
    }

    /**
     * Creates a DecimalTypeConstant function from a token representing a decimal type specification.
     * <p>
     * This function parses tokens in the format DECIMAL_p or DECIMAL_p_s, where 'p' represents
     * the precision (total number of digits) and 's' represents the scale (number of decimal places).
     * The token format uses underscores as separators because parentheses are handled separately
     * by the expression parser.
     *
     * @param tok      the token containing the decimal type specification (e.g., "DECIMAL_10" or "DECIMAL_10_2")
     * @param len      the length of the token
     * @param position the position in the SQL query for error reporting
     * @return a DecimalTypeConstant containing the validated precision and scale
     * @throws SqlException if:
     *                      - precision is not between 1 and MAX_PRECISION
     *                      - scale is not between 0 and MAX_SCALE
     *                      - the token format is invalid or contains non-numeric values
     */
    private Function createDecimalTypeConstant(CharSequence tok, int len, int position) throws SqlException {
        // A decimal type is of the format DECIMAL[_p[_s]], to this point we have only validated `DECIMAL_`.
        int precision;
        int scale = 0;
        if (tok instanceof GenericLexer.FloatingSequencePair) {
            CharSequence cs1 = ((GenericLexer.FloatingSequencePair) tok).cs1;
            precision = DecimalUtil.parsePrecision(position, cs1, 0, cs1.length());
        } else if (tok instanceof GenericLexer.FloatingSequenceTriple) {
            CharSequence cs1 = ((GenericLexer.FloatingSequenceTriple) tok).cs1;
            CharSequence cs2 = ((GenericLexer.FloatingSequenceTriple) tok).cs2;
            precision = DecimalUtil.parsePrecision(position, cs1, 0, cs1.length());
            scale = DecimalUtil.parseScale(position, cs2, 0, cs2.length());
        } else {
            // Slower path
            if (len == DECIMAL_KEYWORD_LENGTH) {
                precision = 18;
                scale = 3;
            } else {
                int sepIndex = Chars.indexOf(tok, 8, '_');
                precision = DecimalUtil.parsePrecision(position, tok, 8, sepIndex == -1 ? len : sepIndex);
                if (sepIndex != -1) {
                    scale = DecimalUtil.parseScale(position, tok, sepIndex + 1, len);
                }
            }
        }

        if (precision <= 0) {
            throw SqlException.position(position)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be greater than zero");
        }
        if (precision > Decimals.MAX_PRECISION) {
            throw SqlException.position(position)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be less than ")
                    .put(Decimals.MAX_PRECISION);
        }
        if (scale < 0) {
            throw SqlException.position(position)
                    .put("Invalid decimal type. The scale (")
                    .put(scale)
                    .put(") must be greater than or equal to zero");
        }
        if (scale > precision) {
            throw SqlException.position(position)
                    .put("Invalid decimal type. The precision (")
                    .put(precision)
                    .put(") must be greater than or equal to the scale (")
                    .put(scale)
                    .put(")");
        }

        return new DecimalTypeConstant(precision, scale);
    }

    private Function createFunction(
            ExpressionNode node,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions
    ) throws SqlException {
        final int argCount = args == null ? 0 : args.size();
        if (node.isJoinKeyEquality
                && argCount == 2
                && ColumnType.isTimestamp(args.getQuick(0).getType())
                && ColumnType.isTimestamp(args.getQuick(1).getType())
                && args.getQuick(0).getType() != args.getQuick(1).getType()) {
            return checkAndCreateFunction(TIMESTAMP_KEY_EQ_FACTORY, args, argPositions, node, configuration);
        }

        final ObjList<FunctionFactoryDescriptor> overload = functionFactoryCache.getOverloadList(node.token);
        if (overload == null) {
            throw invalidFunction(node, args);
        }
        FunctionFactory candidate = null;
        FunctionFactoryDescriptor candidateDescriptor = null;
        boolean candidateSigVarArgConst = false;
        boolean candidateSigVarArg = true;
        int candidateSigArgCount = 0;
        int candidateSigArgTypeScore = -1;
        int bestMatch = MATCH_NO_MATCH;
        boolean isWindowContext = !sqlExecutionContext.getWindowContext().isEmpty();

        if (
                SqlKeywords.isCastKeyword(node.token)
                        && argCount == 2
                        && args.getQuick(1).isConstant()
        ) skipAssigningType:{
            Function arg0 = args.getQuick(0);
            final int fromType = arg0.getType();
            final int castToType = args.getQuick(1).getType();
            // If this the cast into same type, return the first argument
            if (args.getQuick(0).getType() == castToType) {
                return args.getQuick(0);
            }

            // A NULL constant casts to a NULL string, as a NULL value does at runtime. The casts
            // to text fold a constant by formatting it, which would turn the NULL into its
            // sentinel's text, such as 'NaN'.
            if (arg0.isConstant() && arg0.isNullConstant() && ColumnType.isSymbolOrStringOrVarchar(castToType)) {
                arg0.close();
                return Constants.getNullConstant(castToType);
            }

            // We manually handle the float/double to decimal cast here to avoid precision loss
            if (node.lhs.type == ExpressionNode.CONSTANT && ColumnType.isDecimal(castToType) &&
                    (fromType == ColumnType.DOUBLE || fromType == ColumnType.FLOAT)) {
                int precision = ColumnType.getDecimalPrecision(castToType);
                int scale = ColumnType.getDecimalScale(castToType);
                return DecimalUtil.parseDecimalConstant(node.lhs.position, sqlExecutionContext, node.lhs.token, precision, scale);
            }

            // If a bind variable of unknown type appears inside a cast expression, we should
            // assign a default type to it. Otherwise, since casting is a heavily overloaded
            // operation (can cast lots of things to a string/number), we'll end up picking
            // whatever happens to be the first cast function in the traversal order, and force
            // the bind variable to that type. This will then fail when an actual value is bound
            // to the variable, and it's most likely not that arbitrary type.
            if (ColumnType.isUndefined(fromType)) {
                short castToTypeTag = ColumnType.tagOf(castToType);
                final int assignType;
                switch (castToTypeTag) {
                    case ColumnType.VARCHAR:
                    case ColumnType.STRING:
                    case ColumnType.CHAR:
                        assignType = ColumnType.STRING;
                        break;
                    case ColumnType.BYTE:
                    case ColumnType.SHORT:
                    case ColumnType.INT:
                    case ColumnType.LONG:
                    case ColumnType.FLOAT:
                    case ColumnType.DOUBLE:
                        assignType = ColumnType.DOUBLE;
                        break;
                    case ColumnType.ARRAY:
                    case ColumnType.DECIMAL8:
                    case ColumnType.DECIMAL16:
                    case ColumnType.DECIMAL32:
                    case ColumnType.DECIMAL64:
                    case ColumnType.DECIMAL128:
                    case ColumnType.DECIMAL256:
                        assignType = castToType;
                        break;
                    default:
                        break skipAssigningType;
                }
                arg0.assignType(assignType, sqlExecutionContext.getBindVariableService());
                if (assignType == castToType) {
                    if (ColumnType.isArray(castToType)) {
                        isNonThrowing = false;
                    }
                    // Now that that type is assigned, we can return the first argument, no additional cast needed
                    return arg0;
                }
            }
        }

        // These functions compare symbol keys directly, so the cast would only add per-row text hashing.
        CastSymbolToStrFunctionFactory.Func elidedCast = null;
        if (
                argCount > 0
                        && args.getQuick(0) instanceof CastSymbolToStrFunctionFactory.Func cast
                        && isSymbolCastElidable(node.token, cast)
        ) {
            elidedCast = cast;
            args.setQuick(0, cast.getArg());
        }

        undefinedVariables.clear();
        // find all undefined args for the purpose of setting
        // their types when we find suitable candidate function
        for (int i = 0; i < argCount; i++) {
            if (args.getQuick(i).isUndefined()) {
                undefinedVariables.add(i);
            }
        }

        for (int i = 0, n = overload.size(); i < n; i++) {
            final FunctionFactoryDescriptor descriptor = overload.getQuick(i);
            final FunctionFactory factory = descriptor.getFactory();
            int sigArgCount = descriptor.getSigArgCount();

            final boolean sigVarArg;
            final boolean sigVarArgConst;

            if (sigArgCount > 0) {
                final int lastSigArgTypeWithFlags = descriptor.getArgTypeWithFlags(sigArgCount - 1);
                sigVarArg = FunctionFactoryDescriptor.toTypeTag(lastSigArgTypeWithFlags) == ColumnType.VAR_ARG;
                sigVarArgConst = FunctionFactoryDescriptor.isConstant(lastSigArgTypeWithFlags);
            } else {
                sigVarArg = false;
                sigVarArgConst = false;
            }

            if (sigVarArg) {
                sigArgCount--;
            }

            // this is no-arg function, match right away
            if (argCount == 0 && sigArgCount == 0) {
                if (factory.isWindow() == isWindowContext || n == 1) {
                    Function zeroArg = checkAndCreateFunction(factory, args, argPositions, node, configuration);
                    if (isTrackingNonThrowing
                            && isNonThrowing
                            && !(zeroArg instanceof ConstantFunction)
                            && !SqlKeywords.isNowKeyword(node.token)
                            && !SqlKeywords.isNowNsKeyword(node.token)) {
                        if (zeroArg != null && zeroArg.isConstant() && zeroArg.extendedOps() == null && !(zeroArg instanceof TypeConstant)) {
                            zeroArg = functionToConstant(zeroArg);
                        }
                        if (!(zeroArg instanceof ConstantFunction)) {
                            isNonThrowing = false;
                        }
                    }
                    return zeroArg;
                }
                continue;
            }

            // This block resolves ambiguity between variadic functions (e.g., InSymbolFunctionFactory "in(KV)")
            // and array functions (e.g., InSymbolVarcharArrayFunctionFactory "in(KØ[])") when bind variables
            // have undefined types (deferred type inference at bind time).
            //
            // Example Problem: For "symbol_col IN ($1)" where $1 is an undefined bind variable, the default overload
            // rules would match the variadic version "in(KV)" (variadic functions exactly match).
            // However, when there is only one undefined argument, we want "in(KØ[])" to match instead.
            //
            // Solution: When all variadic arguments are undefined, we delegate to the factory's
            // variadicTypeSupportUndefinedBindVariables() method to decide whether to skip this function.
            // This gives more specific signatures (like "in(KØ[]")) a chance to match first.
            //
            // Note: The function matching logic is intricate and fragile. So introduced this as a minimal fix
            // to avoid side effects.
            if (sigVarArg && argCount != sigArgCount) {
                if (argCount < sigArgCount) {
                    continue;
                }
                boolean variadicTypeAreAllUndefinedVariables = true;
                for (int argIdx = sigArgCount; argIdx < argCount; argIdx++) {
                    if (!args.getQuick(argIdx).isUndefined()) {
                        variadicTypeAreAllUndefinedVariables = false;
                        break;
                    }
                }
                if (variadicTypeAreAllUndefinedVariables && !factory.variadicTypeSupportUndefinedBindVariables(args)) {
                    continue;
                }
            }

            // otherwise, is number of arguments the same?
            if (sigArgCount == argCount || (sigVarArg && argCount >= sigArgCount)) {
                int match = sigArgCount == 0 ? MATCH_EXACT_MATCH : MATCH_NO_MATCH;
                int sigArgTypeScore = 0;
                for (int argIdx = 0; argIdx < sigArgCount; argIdx++) {
                    final Function arg = args.getQuick(argIdx);
                    final int sigArgTypeWithFlags = descriptor.getArgTypeWithFlags(argIdx);

                    if (FunctionFactoryDescriptor.isConstant(sigArgTypeWithFlags) && !arg.isConstant()) {
                        match = MATCH_NO_MATCH;
                        break;
                    }

                    final int argType = arg.getType();
                    final short argTypeTag = ColumnType.tagOf(argType);
                    final short sigArgTypeTag = FunctionFactoryDescriptor.toTypeTag(sigArgTypeWithFlags);

                    final boolean sigIsArray = FunctionFactoryDescriptor.isArray(sigArgTypeWithFlags);
                    final boolean argIsArray = argTypeTag == ColumnType.ARRAY;
                    final boolean argIsStringArray = argTypeTag == ColumnType.ARRAY_STRING;
                    final boolean sigIsStringArray = sigArgTypeTag == ColumnType.ARRAY_STRING;
                    if (sigIsArray != argIsArray || sigIsStringArray != argIsStringArray) {
                        if (argType != ColumnType.UNDEFINED) {
                            match = MATCH_NO_MATCH;
                            break;
                        }
                    }
                    if (argIsStringArray) { // give the above checks, implies that sigIsStringArray is also true
                        match = mergeWithExactMatch(match);
                        continue;
                    }
                    if (argIsArray) { // given the above checks, implies that sigIsArray is also true
                        short argElemTypeTag = ColumnType.decodeArrayElementType(argType);

                        if (sigArgTypeTag == argElemTypeTag) {
                            match = mergeWithExactMatch(match);
                            continue;
                        } else if (ArrayConstant.isUntypedEmpty(arg) && sigArgTypeTag == ColumnType.DOUBLE) {
                            // the ARRAY[] literal takes the DOUBLE[] type once this candidate wins
                            match = mergeWithExactMatch(match);
                            continue;
                        } else {
                            match = MATCH_NO_MATCH;
                            break;
                        }
                    }

                    if (sigArgTypeTag == argTypeTag ||
                            (argTypeTag == ColumnType.CHAR &&              // 'a' could also be a string literal, so it should count as proper match
                                    sigArgTypeTag == ColumnType.STRING &&  // for both string and char, otherwise ? > 'a' matches char function even though
                                    factory.supportImplicitCastCharToStr() &&
                                    arg.isConstant() && // bind variable parameter might be a string and throw error during execution.
                                    arg != CharTypeConstant.INSTANCE &&    // Ignore type constant to keep cast(X as char) working
                                    !isNullCharOrderedAgainstNullOrChar(node, args, argIdx)) ||
                            (sigArgTypeTag == ColumnType.GEOHASH && ColumnType.isGeoHash(argType)) ||
                            (sigArgTypeTag == ColumnType.DECIMAL && ColumnType.isDecimal(argType))) {
                        match = mergeWithExactMatch(match);
                        continue;
                    }

                    boolean overloadPossible = false;
                    // we do not want to use any overload when checking the output of a cast() function.
                    // the output must be the exact type as specified by a user. that's the whole point of casting.
                    // for all other functions, else, we want to explore possible casting opportunities
                    //
                    // output of a cast() function is always the 2nd argument in a function signature
                    if (argIdx != 1 || !SqlKeywords.isCastKeyword(node.token)) {
                        int overloadDistance = ColumnType.overloadDistance(argTypeTag, sigArgTypeTag); // NULL to any is 0

                        if (argTypeTag == ColumnType.STRING && sigArgTypeTag == ColumnType.CHAR) {
                            if (arg.isConstant()) {
                                // string longer than 1 char can't be cast to char implicitly
                                if (arg.getStrLen(null) > 1) {
                                    overloadDistance = ColumnType.OVERLOAD_NONE;
                                }
                            } else {
                                // prefer CHAR -> STRING to STRING -> CHAR conversion
                                overloadDistance = 2 * overloadDistance;
                            }
                        } else if (argTypeTag == ColumnType.CHAR && sigArgTypeTag == ColumnType.STRING && !factory.supportImplicitCastCharToStr()) {
                            overloadDistance = ColumnType.OVERLOAD_NONE;
                        }

                        sigArgTypeScore += overloadDistance;
                        overloadPossible = overloadDistance != ColumnType.OVERLOAD_NONE;
                        overloadPossible |= arg.isUndefined();
                    }
                    // can we use overload mechanism?
                    if (overloadPossible) {
                        switch (match) {
                            case MATCH_NO_MATCH: // no match?
                                if (argTypeTag == ColumnType.NULL) {
                                    match = MATCH_PARTIAL_MATCH;
                                } else {
                                    match = MATCH_FUZZY_MATCH; // upgrade to fuzzy match
                                }
                                break;
                            case MATCH_EXACT_MATCH: // was it full match so far? ? oh, well, fuzzy now
                                match = MATCH_PARTIAL_MATCH; // downgrade
                                break;
                            default:
                                break; // don't change match otherwise
                        }
                    } else {
                        // types mismatch
                        match = MATCH_NO_MATCH;
                        break;
                    }
                }

                if (match == MATCH_NO_MATCH) {
                    continue;
                }

                if (isWindowContext != factory.isWindow()) {
                    match = MATCH_FUZZY_MATCH;
                    sigArgTypeScore += 20;
                } else if (factory.isWindow()) { // make windowFunction high priority when isWindowContext
                    sigArgTypeScore -= 20;
                }

                if (match == MATCH_EXACT_MATCH || match >= bestMatch) {
                    // exact match may be?
                    // special case - if signature enforces constant vararg we
                    // have to ensure all args are indeed constant

                    // when match is the same, prefer non-var-arg functions
                    if (match == bestMatch && sigVarArg && !candidateSigVarArg) {
                        continue;
                    }

                    if (match != MATCH_EXACT_MATCH) {
                        if (candidateSigArgTypeScore > sigArgTypeScore || bestMatch < match) {
                            candidate = factory;
                            candidateDescriptor = descriptor;
                            candidateSigArgCount = sigArgCount;
                            candidateSigVarArg = sigVarArg;
                            candidateSigVarArgConst = sigVarArgConst;
                            candidateSigArgTypeScore = sigArgTypeScore;
                        }
                        bestMatch = match;
                    } else {
                        candidate = factory;
                        candidateDescriptor = descriptor;
                        candidateSigArgCount = sigArgCount;
                        candidateSigVarArg = sigVarArg;
                        candidateSigVarArgConst = sigVarArgConst;
                        bestMatch = match;
                        if (isWindowContext == factory.isWindow()) {
                            break;
                        }
                    }
                }
            }
        }

        if (candidate == null) {
            if (elidedCast != null) {
                // Errors name the type the user wrote; a retry below elides the cast again.
                args.setQuick(0, elidedCast);
            }
            // no signature match. A CURSOR argument may be a scalar boolean sub-query used in
            // boolean context (e.g. "a and (select b from x)"); coerce such arguments to
            // BOOLEAN and retry once. Coerced arguments are no longer CURSOR-typed, so the
            // retry cannot recurse further.
            boolean coerced = false;
            for (int i = 0; i < argCount; i++) {
                final Function wrapped = BooleanSubQueryFunction.maybeWrap(args.getQuick(i), argPositions.getQuick(i));
                if (wrapped != null) {
                    args.setQuick(i, wrapped);
                    coerced = true;
                }
            }
            if (coerced) {
                return createFunction(node, args, argPositions);
            }

            // find the best descriptor for a helpful error message
            if (overload.size() == 1) {
                candidateDescriptor = overload.getQuick(0);
            } else {
                // multiple overloads: filter by context (window vs group-by) to find the relevant one
                FunctionFactoryDescriptor contextMatch = null;
                int contextMatchCount = 0;
                for (int i = 0, n = overload.size(); i < n; i++) {
                    FunctionFactoryDescriptor d = overload.getQuick(i);
                    if (isWindowContext == d.getFactory().isWindow()) {
                        contextMatch = d;
                        contextMatchCount++;
                    }
                }
                if (contextMatchCount == 1) {
                    candidateDescriptor = contextMatch;
                }
            }
            throw invalidArgument(node, args, argPositions, candidateDescriptor);
        }

        if (candidateSigVarArgConst) {
            for (int k = candidateSigArgCount; k < argCount; k++) {
                Function func = args.getQuick(k);
                if (!(func.isConstant() || func.isRuntimeConstant())) {
                    final SqlException ex = SqlException.$(argPositions.getQuick(k), "constant expected");
                    Misc.freeObjList(args, ex);
                    throw ex;
                }
            }
        }
        boolean hasArgThrowingConversion = false;
        boolean hasWrappedNonConstDecimalArg = false;
        // The arguments are off the function stack, so a failure to type or convert one closes
        // them here, as the checks above do.
        final boolean isCast;
        try {
            // resolve previously UNDEFINED function types
            for (int i = 0, n = undefinedVariables.size(); i < n; i++) {
                final int pos = undefinedVariables.getQuick(i);
                if (pos < candidateSigArgCount) {
                    // assign arguments based on the candidate function descriptor
                    int t = candidateDescriptor.getArgTypeWithFlags(pos);
                    final short sigArgType = FunctionFactoryDescriptor.toTypeTag(t);
                    final int argType;
                    if (FunctionFactoryDescriptor.isArray(t)) {
                        // allow varchar array only if the element type in signature is varchar
                        argType = ColumnType.encodeArrayTypeWithWeakDims(sigArgType, sigArgType != ColumnType.VARCHAR);
                    } else {
                        argType = sigArgType;
                    }
                    args.getQuick(pos).assignType(argType, sqlExecutionContext.getBindVariableService());
                } else {
                    // in case of vararg it is possible that we have more undefined variables than args in the function descriptor,
                    // assign type to all remaining undefined variables based on the preference of the candidate function factory
                    int type = candidate.resolvePreferredVariadicType(argPositions.getQuick(pos), pos, args);
                    args.getQuick(pos).assignType(type, sqlExecutionContext.getBindVariableService());
                }
            }

            isCast = SqlKeywords.isCastKeyword(node.token);
            if (isCast && argCount == 2) {
                final Function castArg = args.getQuick(0);
                if (!castArg.isConstant() && isThrowingExplicitCast(castArg.getType(), args.getQuick(1).getType())) {
                    hasThrowingConversion = true;
                }
            }
            for (int k = 0; k < candidateSigArgCount; k++) {
                final Function arg = args.getQuick(k);
                final int sigArgType = candidateDescriptor.getArgTypeWithFlags(k);
                final short sigArgTypeTag = FunctionFactoryDescriptor.toTypeTag(sigArgType);
                final short argTypeTag = ColumnType.tagOf(arg.getType());

                if (!isCast
                        && argTypeTag != sigArgTypeTag
                        && argTypeTag != ColumnType.NULL
                        && isThrowingImplicitArgConversion(arg.getType(), sigArgTypeTag, arg.isConstant())) {
                    hasThrowingConversion = true;
                    hasArgThrowingConversion = true;
                }

                if (ArrayConstant.isUntypedEmpty(arg) && FunctionFactoryDescriptor.isArray(sigArgType)) {
                    // type the ARRAY[] literal the same way ARRAY[]::DOUBLE[] does
                    arg.assignType(
                            ColumnType.encodeArrayType(sigArgTypeTag, ColumnType.decodeArrayDimensionality(arg.getType())),
                            sqlExecutionContext.getBindVariableService()
                    );
                } else if (argTypeTag == ColumnType.DOUBLE && arg.isConstant() && Numbers.isNull(arg.getDouble(null))) {
                    // substitute NaNs with appropriate types
                    if (sigArgTypeTag == ColumnType.LONG) {
                        setConvertedArg(args, k, arg, LongConstant.NULL);
                    } else if (sigArgTypeTag == ColumnType.INT) {
                        setConvertedArg(args, k, arg, IntConstant.NULL);
                    }
                } else if ((argTypeTag == ColumnType.STRING || argTypeTag == ColumnType.SYMBOL || argTypeTag == ColumnType.VARCHAR) && arg.isConstant()) {
                    if (sigArgTypeTag == ColumnType.TIMESTAMP) {
                        int position = argPositions.getQuick(k);
                        CharSequence timestampStr = arg.getStrA(null);
                        // Adaptive precision: prefer nano if the string has nanosecond precision
                        int adaptiveType = getAdaptiveTimestampType(timestampStr, sigArgType);
                        long timestamp = parseTimestamp(adaptiveType, timestampStr, position);
                        setConvertedArg(args, k, arg, TimestampConstant.newInstance(timestamp, adaptiveType));
                    } else if (sigArgTypeTag == ColumnType.DATE) {
                        int position = argPositions.getQuick(k);
                        long millis = parseDate(arg.getStrA(null), position);
                        setConvertedArg(args, k, arg, DateConstant.newInstance(millis));
                    }
                } else if (argTypeTag == ColumnType.UUID && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastUuidToStrFunctionFactory.Func(arg));
                } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastIPv4ToStrFunctionFactory.Func(arg));
                } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.VARCHAR) {
                    args.setQuick(k, new CastIPv4ToVarcharFunctionFactory.Func(arg));
                } else if (argTypeTag == ColumnType.INTERVAL && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastIntervalToStrFunctionFactory.Func(arg));
                } else if (argTypeTag == ColumnType.INT && sigArgTypeTag == ColumnType.DECIMAL) {
                    final Function decimalCast = CastIntToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext);
                    if (!(decimalCast instanceof ConstantFunction)) {
                        hasWrappedNonConstDecimalArg = true;
                    }
                    setConvertedArg(args, k, arg, decimalCast);
                } else if (argTypeTag == ColumnType.LONG && sigArgTypeTag == ColumnType.DECIMAL) {
                    final Function decimalCast = CastLongToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext.getDecimal256());
                    if (!(decimalCast instanceof ConstantFunction)) {
                        hasWrappedNonConstDecimalArg = true;
                    }
                    setConvertedArg(args, k, arg, decimalCast);
                } else if (argTypeTag == ColumnType.SHORT && sigArgTypeTag == ColumnType.DECIMAL) {
                    final Function decimalCast = CastShortToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext);
                    if (!(decimalCast instanceof ConstantFunction)) {
                        hasWrappedNonConstDecimalArg = true;
                    }
                    setConvertedArg(args, k, arg, decimalCast);
                } else if (argTypeTag == ColumnType.BYTE && sigArgTypeTag == ColumnType.DECIMAL) {
                    final Function decimalCast = CastByteToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext);
                    if (!(decimalCast instanceof ConstantFunction)) {
                        hasWrappedNonConstDecimalArg = true;
                    }
                    setConvertedArg(args, k, arg, decimalCast);
                }
            }
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }
        // An untyped NULL literal as the value argument of a polymorphic window function (lead, min,
        // sum, nth_value, ...) is ambiguous: it ties across every typed variant (NULL to any type has
        // zero overload distance), so the winner - and the resulting behaviour - depends on classpath
        // scan order. Different winners give different observable behaviour: a clean rejection on one
        // platform, a "not yet implemented for NULL" factory error on another, or even silent acceptance
        // returning NULLs. Reject it deterministically here, before any factory runs, so the user gets
        // the same clear "cast it" error everywhere. Window functions with a single overload (e.g. ntile,
        // whose argument is a bucket count rather than a value) resolve deterministically and keep their
        // own argument validation.
        if (isWindowContext && candidate.isWindow() && argCount > 0
                && ColumnType.tagOf(args.getQuick(0).getType()) == ColumnType.NULL
                && countWindowOverloads(overload) > 1) {
            final SqlException ex = SqlException.$(node.position, "window function ").put(node.token).put(" does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double");
            Misc.freeObjList(args, ex);
            throw ex;
        }
        if (argCount == 2 && (Chars.equals(node.token, '<') || Chars.equals(node.token, '>'))) {
            final Function a0 = args.getQuick(0);
            final Function a1 = args.getQuick(1);
            final int t0 = a0.getType();
            final int t1 = a1.getType();
            if ((t0 == ColumnType.IPv4 && ColumnType.isSymbolOrStringOrVarchar(t1) && !a1.isConstant())
                    || (t1 == ColumnType.IPv4 && ColumnType.isSymbolOrStringOrVarchar(t0) && !a0.isConstant())
                    || (ColumnType.isTimestampNano(t0) && ColumnType.isTimestampMicro(t1))
                    || (ColumnType.isTimestampNano(t1) && ColumnType.isTimestampMicro(t0))) {
                hasThrowingConversion = true;
            }
        }
        boolean varArgHasChar = false;
        boolean varArgHasStringy = false;
        boolean varArgHasTimestampMicro = false;
        if (candidateSigVarArg && candidateSigArgCount < argCount) {
            for (int k = candidateSigArgCount; k < argCount; k++) {
                final int argType = args.getQuick(k).getType();
                if (ColumnType.isChar(argType)) {
                    varArgHasChar = true;
                } else if (ColumnType.isSymbolOrStringOrVarchar(argType)) {
                    varArgHasStringy = true;
                } else if (ColumnType.isTimestampMicro(argType)) {
                    varArgHasTimestampMicro = true;
                }
            }
        }
        final boolean isCallNonThrowing = isTrackingNonThrowing
                && isNonThrowing
                && !hasArgThrowingConversion
                && !hasWrappedNonConstDecimalArg
                && isNonThrowingCall(node.token, args, argCount, isCast);
        Function result = checkAndCreateFunction(candidate, args, argPositions, node, configuration);
        if (isTrackingNonThrowing && isNonThrowing && !isCallNonThrowing && !(result instanceof ConstantFunction)) {
            if (result != null && result.isConstant() && result.extendedOps() == null && !(result instanceof TypeConstant)) {
                result = functionToConstant(result);
            }
            if (!(result instanceof ConstantFunction)) {
                isNonThrowing = false;
            }
        }
        if (result != null && !result.isConstant() && (varArgHasChar || varArgHasStringy || varArgHasTimestampMicro)) {
            final int resultType = result.getType();
            if ((varArgHasChar && SqlOptimiser.isThrowingInequalityOtherType(resultType, ColumnType.CHAR))
                    || (varArgHasStringy && SqlOptimiser.isThrowingInequalityOtherType(resultType, ColumnType.STRING))
                    || (varArgHasTimestampMicro && ColumnType.isTimestampNano(resultType))) {
                hasThrowingConversion = true;
            }
        }
        return result;
    }

    @Nullable
    private Function createImplicitCastOrNull(int position, Function function, int toType) throws SqlException {
        int fromType = function.getType();
        switch (fromType) {
            case ColumnType.STRING:
            case ColumnType.SYMBOL:
                if (toType == ColumnType.UUID) {
                    return new CastStrToUuidFunctionFactory.Func(function);
                } else if (ColumnType.isTimestamp(toType)) {
                    return new CastStrToTimestampFunctionFactory.Func(function, toType);
                } else if (ColumnType.isArray(toType)) {
                    assert ColumnType.decodeArrayElementType(toType) == ColumnType.DOUBLE;
                    return new CastStrToDoubleArrayFunctionFactory.Func(function, toType);
                } else if (ColumnType.isGeoHash(toType)) {
                    return CastStrToGeoHashFunctionFactory.newInstance(position, toType, function);
                } else if (ColumnType.isDecimal(toType)) {
                    return CastStrToDecimalFunctionFactory.newInstance(sqlExecutionContext.getDecimal256(), position, toType, function);
                }
                break;
            case ColumnType.VARCHAR:
                if (toType == ColumnType.UUID) {
                    return new CastVarcharToUuidFunctionFactory.Func(function);
                } else if (ColumnType.isTimestamp(toType)) {
                    return new CastVarcharToTimestampFunctionFactory.Func(function, toType);
                } else if (ColumnType.isGeoHash(toType)) {
                    return CastVarcharToGeoHashFunctionFactory.newInstance(position, toType, function);
                } else if (ColumnType.isDecimal(toType)) {
                    return CastVarcharToDecimalFunctionFactory.newInstance(sqlExecutionContext.getDecimal256(), position, toType, function);
                }
                break;
            case ColumnType.UUID:
                if (toType == ColumnType.STRING) {
                    return new CastUuidToStrFunctionFactory.Func(function);
                } else if (toType == ColumnType.VARCHAR) {
                    return new CastUuidToVarcharFunctionFactory.Func(function);
                }
                break;
            case ColumnType.CHAR:
                if (toType == ColumnType.SYMBOL) {
                    return new CastCharToSymbolFunctionFactory.Func(function);
                } else if (ColumnType.isDecimal(toType)) {
                    return CastStrToDecimalFunctionFactory.newInstance(sqlExecutionContext.getDecimal256(), position, toType, function);
                }
                break;
            case ColumnType.IPv4:
                if (toType == ColumnType.STRING) {
                    return new CastIPv4ToStrFunctionFactory.Func(function);
                }
                if (toType == ColumnType.VARCHAR) {
                    return new CastIPv4ToVarcharFunctionFactory.Func(function);
                }
                break;
            default:
                if (ColumnType.isGeoHash(fromType)) {
                    int fromGeoBits = ColumnType.getGeoHashBits(fromType);
                    int toGeoBits = ColumnType.getGeoHashBits(toType);
                    if (ColumnType.isGeoHash(toType) && toGeoBits < fromGeoBits) {
                        return CastGeoHashToGeoHashFunctionFactory.newInstance(position, function, toType, fromType);
                    }
                }
                break;
        }
        if (ColumnType.isDecimal(toType)) {
            return DecimalUtil.getImplicitCastFunction(function, position, toType, sqlExecutionContext);
        }
        return null;
    }

    private Function createIndexParameter(int variableIndex, int position) throws SqlException {
        Function function = getBindVariableService().getFunction(variableIndex);
        if (function == null) {
            // bind variable is undefined
            return new IndexedParameterLinkFunction(variableIndex, ColumnType.UNDEFINED, position);
        }
        return new IndexedParameterLinkFunction(variableIndex, function.getType(), position);
    }

    private Function createNamedParameter(int position, CharSequence name) throws SqlException {
        Function function = getBindVariableService().getFunction(name);
        if (function == null) {
            throw SqlException.position(position).put("undefined bind variable: ").put(name);
        }
        return new NamedParameterLinkFunction(Chars.toString(name), function.getType());
    }

    /**
     * Extracts the year from a timestamp string.
     * Supports formats like "YYYY-MM-DD...", "YYYY/MM/DD...", etc.
     *
     * @param timestampStr the timestamp string
     * @return the year, or -1 if cannot be extracted
     */
    private int extractYearFromTimestamp(CharSequence timestampStr) {
        if (timestampStr == null || timestampStr.length() < 4) {
            return -1;
        }

        // Look for the first 4 consecutive digits at the start
        int yearStart = 0;
        int digitCount = 0;

        for (int i = 0; i < timestampStr.length() && i < 10; i++) { // Limit search to first 10 chars
            char c = timestampStr.charAt(i);
            if (c >= '0' && c <= '9') {
                if (digitCount == 0) {
                    yearStart = i;
                }
                digitCount++;
                if (digitCount == 4) {
                    // Found 4 consecutive digits, extract as year
                    try {
                        return Numbers.parseInt(timestampStr, yearStart, yearStart + 4);
                    } catch (NumericException e) {
                        return -1;
                    }
                }
            } else {
                digitCount = 0; // Reset if non-digit found
            }
        }

        return -1; // Could not extract year
    }

    private Function functionToConstant(Function function) {
        Function newFunction;
        try {
            newFunction = functionToConstant0(function);
        } catch (Throwable th) {
            function.close();
            throw th;
        }

        // Sometimes functionToConstant0 returns same instance as passed in parameter
        if (newFunction != function) {
            // and we want to close underlying function only in case it's different form returned newFunction
            function.close();
        }
        return newFunction;
    }

    private Function functionToConstant0(Function function) {
        int type = function.getType();
        switch (ColumnType.tagOf(type)) {
            case ColumnType.INT:
                if (function instanceof IntConstant) {
                    return function;
                } else {
                    final int intConst = function.getInt(null);
                    return intConst == Numbers.INT_NULL ? IntConstant.NULL : IntConstant.newInstance(intConst);
                }
            case ColumnType.BOOLEAN:
                if (function instanceof BooleanConstant) {
                    return function;
                } else {
                    return BooleanConstant.of(function.getBool(null));
                }
            case ColumnType.BYTE:
                if (function instanceof ByteConstant) {
                    return function;
                } else {
                    return ByteConstant.newInstance(function.getByte(null));
                }
            case ColumnType.SHORT:
                if (function instanceof ShortConstant) {
                    return function;
                } else {
                    return ShortConstant.newInstance(function.getShort(null));
                }
            case ColumnType.CHAR:
                if (function instanceof CharConstant) {
                    return function;
                } else {
                    return CharConstant.newInstance(function.getChar(null));
                }
            case ColumnType.FLOAT:
                if (function instanceof FloatConstant) {
                    return function;
                } else {
                    return FloatConstant.newInstance(function.getFloat(null));
                }
            case ColumnType.DOUBLE:
                if (function instanceof DoubleConstant) {
                    return function;
                } else {
                    return DoubleConstant.newInstance(function.getDouble(null));
                }
            case ColumnType.LONG:
                if (function instanceof LongConstant) {
                    return function;
                } else {
                    return LongConstant.newInstance(function.getLong(null));
                }
            case ColumnType.LONG256:
                if (function instanceof Long256Constant) {
                    return function;
                } else {
                    return new Long256Constant(function.getLong256A(null));
                }
            case ColumnType.GEOBYTE:
                if (function instanceof GeoByteConstant) {
                    return function;
                } else {
                    return new GeoByteConstant(function.getGeoByte(null), type);
                }
            case ColumnType.GEOSHORT:
                if (function instanceof GeoShortConstant) {
                    return function;
                } else {
                    return new GeoShortConstant(function.getGeoShort(null), type);
                }
            case ColumnType.GEOINT:
                if (function instanceof GeoIntConstant) {
                    return function;
                } else {
                    return new GeoIntConstant(function.getGeoInt(null), type);
                }
            case ColumnType.GEOLONG:
                if (function instanceof GeoLongConstant) {
                    return function;
                } else {
                    return new GeoLongConstant(function.getGeoLong(null), type);
                }
            case ColumnType.DATE:
                if (function instanceof DateConstant) {
                    return function;
                } else {
                    return DateConstant.newInstance(function.getDate(null));
                }
            case ColumnType.STRING:
                if (function instanceof StrConstant) {
                    return function;
                } else {
                    return StrConstant.newInstance(function.getStrA(null));
                }
            case ColumnType.VARCHAR:
                if (function instanceof VarcharConstant) {
                    return function;
                } else {
                    return VarcharConstant.newInstance(function.getVarcharA(null));
                }
            case ColumnType.SYMBOL:
                if (function instanceof SymbolConstant) {
                    return function;
                }
                return SymbolConstant.newInstance(function.getSymbol(null));
            case ColumnType.TIMESTAMP:
                if (function instanceof TimestampConstant) {
                    return function;
                } else {
                    return TimestampConstant.newInstance(function.getTimestamp(null), type);
                }
            case ColumnType.UUID:
                if (function instanceof UuidConstant) {
                    return function;
                } else {
                    return new UuidConstant(function.getLong128Lo(null), function.getLong128Hi(null));
                }
            case ColumnType.IPv4:
                if (function instanceof IPv4Constant) {
                    return function;
                } else {
                    return IPv4Constant.newInstance(function.getIPv4(null));
                }
            case ColumnType.ARRAY:
                if (function instanceof ArrayConstant) {
                    return function;
                }
                ArrayView array = function.getArray(null);
                if (array instanceof FunctionArray) {
                    return new ArrayConstant((FunctionArray) array);
                }
                return function;
            case ColumnType.DECIMAL8:
                if (function instanceof Decimal8Constant) {
                    return function;
                } else {
                    return new Decimal8Constant(function.getDecimal8(null), type);
                }
            case ColumnType.DECIMAL16:
                if (function instanceof Decimal16Constant) {
                    return function;
                } else {
                    return new Decimal16Constant(function.getDecimal16(null), type);
                }
            case ColumnType.DECIMAL32:
                if (function instanceof Decimal32Constant) {
                    return function;
                } else {
                    return new Decimal32Constant(function.getDecimal32(null), type);
                }
            case ColumnType.DECIMAL64:
                if (function instanceof Decimal64Constant) {
                    return function;
                } else {
                    return new Decimal64Constant(function.getDecimal64(null), type);
                }
            case ColumnType.DECIMAL128:
                if (function instanceof Decimal128Constant) {
                    return function;
                } else {
                    Decimal128 d = Misc.getThreadLocalDecimal128();
                    function.getDecimal128(null, d);
                    return new Decimal128Constant(
                            d.getHigh(),
                            d.getLow(),
                            type
                    );
                }
            case ColumnType.DECIMAL256:
                if (function instanceof Decimal256Constant) {
                    return function;
                } else {
                    Decimal256 d = Misc.getThreadLocalDecimal256();
                    function.getDecimal256(null, d);
                    return new Decimal256Constant(
                            d.getHh(),
                            d.getHl(),
                            d.getLh(),
                            d.getLl(),
                            type
                    );
                }
            default:
                return function;
        }
    }

    /**
     * Determines the appropriate timestamp type based on the string precision and year range.
     * If the string contains nanosecond precision (more than 6 digits after seconds) and
     * the year is within nano timestamp range (< 2262), returns nano type;
     * otherwise returns the original signature type.
     *
     * @param timestampStr the timestamp string to analyze
     * @param sigArgType   the original signature argument type
     * @return adaptive timestamp type (nano if detected and within range, otherwise original)
     */
    private int getAdaptiveTimestampType(CharSequence timestampStr, int sigArgType) {
        if (timestampStr == null || timestampStr.isEmpty()) {
            return FunctionFactoryDescriptor.toType(sigArgType);
        }

        // Extract year from timestamp string to check nano range
        int year = extractYearFromTimestamp(timestampStr);
        if (year >= 2262) {
            // Year is beyond nano timestamp range, use original type
            return FunctionFactoryDescriptor.toType(sigArgType);
        }

        // Look for fractional seconds part after last '.' or ':'
        int lastDot = -1;
        for (int i = timestampStr.length() - 1; i >= 0; i--) {
            char c = timestampStr.charAt(i);
            if (c == '.' || c == ':') {
                lastDot = i;
                break;
            }
            // Stop if we hit a space or non-digit (except for timezone indicators)
            if (c == ' ' || c == 'T' || c == '+' || c == '-') {
                break;
            }
        }

        if (lastDot >= 0 && lastDot < timestampStr.length() - 1) {
            // Count digits after the dot/colon until we hit non-digit
            int digitCount = 0;
            for (int i = lastDot + 1; i < timestampStr.length(); i++) {
                char c = timestampStr.charAt(i);
                if (c >= '0' && c <= '9') {
                    digitCount++;
                } else {
                    break; // Stop at timezone or other non-digit characters
                }
            }

            // If more than 6 digits (microsecond precision) and within nano range, use nanosecond type
            if (digitCount > 6) {
                return ColumnType.TIMESTAMP_NANO;
            }
        }

        return FunctionFactoryDescriptor.toType(sigArgType); // Use original signature type
    }

    @NotNull
    private BindVariableService getBindVariableService() throws SqlException {
        final BindVariableService bindVariableService = sqlExecutionContext.getBindVariableService();
        if (bindVariableService == null) {
            throw SqlException.$(0, "bind variable service is not provided");
        }
        return bindVariableService;
    }

    private int mergeWithExactMatch(int match) {
        return match == MATCH_NO_MATCH ? MATCH_EXACT_MATCH
                : match == MATCH_FUZZY_MATCH ? MATCH_PARTIAL_MATCH
                  : match;
    }

    private Function parseFunction(
            ExpressionNode node,
            RecordMetadata metadata,
            SqlExecutionContext executionContext,
            boolean isTrackingVarSize,
            boolean isTrackingNonThrowing
    ) throws SqlException {
        this.sqlExecutionContext = executionContext;
        this.lastFunctionFactorySignature = null;
        this.hasVarSizeArgument = false;
        // A sub-query operand re-enters this method through createCursorFunction() while the outer
        // traversal still holds its pending operands on the same stacks.
        final int functionDepth = functionStack.size();
        final int positionDepth = positionStack.size();
        final int nodeFlagsDepth = nodeFlagsStack.size();
        final boolean isPrevTrackingVarSize = this.isTrackingVarSizeArgument;
        final boolean prevHasRuntimeConst = this.hasRuntimeConst;
        final boolean prevHasThrowingConversion = this.hasThrowingConversion;
        final boolean prevIsNonThrowing = this.isNonThrowing;
        final boolean prevIsTrackingNonThrowing = this.isTrackingNonThrowing;
        final boolean isReentrant = functionDepth > 0 || this.metadata != null;
        this.isTrackingVarSizeArgument = isTrackingVarSize;
        this.hasRuntimeConst = false;
        this.hasThrowingConversion = false;
        this.isTrackingNonThrowing = isTrackingNonThrowing;
        this.isNonThrowing = isTrackingNonThrowing;
        this.isLastFunctionNonThrowing = false;

        if (this.metadata != null) {
            metadataStack.push(this.metadata);
        }
        try {
            this.metadata = metadata;
            if (node != null) {
                node.reassociateConstants(configuration.getCairoSqlLegacyOperatorPrecedence());
            }
            try {
                traverseAlgo.traverse(node, this);
            } catch (Exception e) {
                // Release the functions this call parsed best-effort: keep closing the rest even if one
                // close() throws, and fold close failures into e as suppressed instead of masking it.
                // Entries below the depths belong to the outer traversal. It frees them if the failure
                // reaches it, and keeps parsing with them if a nested caller falls back instead.
                for (int i = functionStack.size(); i > functionDepth; i--) {
                    Misc.free(functionStack.poll(), e);
                }
                for (int i = positionStack.size(); i > positionDepth; i--) {
                    positionStack.pop();
                }
                this.hasVarSizeArgument = false;
                throw e;
            }

            final Function function = functionStack.poll();
            positionStack.pop();
            assert positionStack.size() == functionStack.size();
            final int rootFlags = isTrackingVarSize && nodeFlagsStack.size() > nodeFlagsDepth ? nodeFlagsStack.pop() : 0;
            assert !isTrackingVarSize || nodeFlagsStack.size() == nodeFlagsDepth;
            this.hasVarSizeArgument = false;
            final Function result;
            if (function != null && function.isConstant() && function.extendedOps() == null) {
                final Function folded = functionToConstant(function);
                if (isTrackingNonThrowing && folded instanceof ConstantFunction) {
                    this.isNonThrowing = true;
                }
                result = folded;
            } else {
                result = function;
            }
            if (isTrackingVarSize) {
                this.hasVarSizeArgument = (rootFlags & NODE_FLAG_HAS_VAR_SIZE_ARG) != 0;
            }
            this.isLastFunctionNonThrowing = this.isNonThrowing;
            return result;
        } finally {
            this.isTrackingVarSizeArgument = isPrevTrackingVarSize;
            while (nodeFlagsStack.size() > nodeFlagsDepth) {
                nodeFlagsStack.pop();
            }
            this.hasRuntimeConst = prevHasRuntimeConst;
            this.isNonThrowing = prevIsNonThrowing;
            this.isTrackingNonThrowing = prevIsTrackingNonThrowing;
            if (isReentrant) {
                this.hasThrowingConversion |= prevHasThrowingConversion;
            }
            if (metadataStack.isEmpty()) {
                this.metadata = null;
            } else {
                this.metadata = metadataStack.poll();
            }
        }
    }

    private Function parseIndexedParameter(int position, CharSequence name) throws SqlException {
        // get variable index from token
        try {
            final int variableIndex = Numbers.parseInt(name, 1, name.length());
            if (variableIndex < 1) {
                throw SqlException.$(position, "invalid bind variable index [value=").put(variableIndex).put(']');
            }
            return createIndexParameter(variableIndex - 1, position);
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid bind variable index [value=").put(name).put(']');
        }
    }

    private long parseTimestamp(int timestampType, CharSequence str, int position) throws SqlException {
        try {
            return ColumnType.getTimestampDriver(timestampType).parseFloorLiteral(str);
        } catch (NumericException e) {
            throw SqlException.invalidDate(str, position);
        }
    }

    static {
        for (int i = 0, n = SqlCompilerImpl.sqlControlSymbols.size(); i < n; i++) {
            FunctionFactoryCache.invalidFunctionNames.add(SqlCompilerImpl.sqlControlSymbols.getQuick(i));
        }
        FunctionFactoryCache.invalidFunctionNameChars.add(' ');
        FunctionFactoryCache.invalidFunctionNameChars.add('\"');
        FunctionFactoryCache.invalidFunctionNameChars.add('\'');
        NON_THROWING_UNARY_BINARY_FUNCS.add("md5");
        NON_THROWING_UNARY_BINARY_FUNCS.add("sha1");
        NON_THROWING_UNARY_BINARY_FUNCS.add("sha256");
        NON_THROWING_UNARY_BINARY_FUNCS.add("length");
        NON_THROWING_UNARY_DATE_FUNCS.add("day");
        NON_THROWING_UNARY_DATE_FUNCS.add("hour");
        NON_THROWING_UNARY_DATE_FUNCS.add("minute");
        NON_THROWING_UNARY_DATE_FUNCS.add("month");
        NON_THROWING_UNARY_DATE_FUNCS.add("second");
        NON_THROWING_UNARY_DATE_FUNCS.add("year");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("abs");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("ceil");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("ceiling");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("floor");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("round");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("sign");
        NON_THROWING_UNARY_NUMERIC_FUNCS.add("sqrt");
        NON_THROWING_UNARY_STR_FUNCS.add("md5");
        NON_THROWING_UNARY_STR_FUNCS.add("sha1");
        NON_THROWING_UNARY_STR_FUNCS.add("sha256");
        NON_THROWING_UNARY_STR_FUNCS.add("lower");
        NON_THROWING_UNARY_STR_FUNCS.add("to_lowercase");
        NON_THROWING_UNARY_STR_FUNCS.add("upper");
        NON_THROWING_UNARY_STR_FUNCS.add("to_uppercase");
        NON_THROWING_UNARY_STR_FUNCS.add("trim");
        NON_THROWING_UNARY_STR_FUNCS.add("ltrim");
        NON_THROWING_UNARY_STR_FUNCS.add("rtrim");
        NON_THROWING_UNARY_STR_FUNCS.add("length");
        NON_THROWING_UNARY_STR_FUNCS.add("length_bytes");
        NON_THROWING_UNARY_STR_FUNCS.add("to_timestamp");
        NON_THROWING_UNARY_STR_FUNCS.add("to_timestamp_ns");
    }
}
