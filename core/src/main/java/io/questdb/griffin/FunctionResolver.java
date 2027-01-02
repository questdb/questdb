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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PolicyTextFunctionFactory;
import io.questdb.griffin.engine.functions.RuntimeConstFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.engine.functions.TemporalTextFunctionFactory;
import io.questdb.griffin.engine.functions.array.ArrayCreateFunctionFactory;
import io.questdb.griffin.engine.functions.bind.IndexedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bind.NamedParameterLinkFunction;
import io.questdb.griffin.engine.functions.bool.AndFunctionFactory;
import io.questdb.griffin.engine.functions.bool.BooleanSubQueryFunction;
import io.questdb.griffin.engine.functions.cast.AbstractCastToLong256Function;
import io.questdb.griffin.engine.functions.cast.CastByteToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastByteToLong256FunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastCharToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastGeoHashToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIPv4ToVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntToLong256FunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastIntervalToStrFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastLongToLong256FunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastShortToLong256FunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDecimalFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToDoubleArrayFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToTimestampFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastStrToUuidFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastSymbolToIntFunctionFactory;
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
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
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
import io.questdb.griffin.engine.functions.columns.StrArrayColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.columns.UuidColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.conditional.SwitchFunctionFactory;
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
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.Long256Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullArrayConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.functions.window.AbstractWindowFunctionFactory;
import io.questdb.griffin.engine.functions.window.FollowingRowsFrame;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DecimalParser;
import io.questdb.std.Decimals;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Trimmable;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.SqlKeywords.*;

/**
 * Resolves and constructs functions for every consumer that builds them: literal constants, bind variables and
 * calls. A call resolves in phases over its bound arguments (via {@link #resolveCastOrOverloadBound},
 * {@link #coerceArgumentsBound}, {@link #convertTemporalTextBound} / {@link #convertPolicyTextBound}) or over
 * already-built functions ({@link #resolveCastOrOverload}, {@link #coerceArguments}, {@link #convertTemporalText},
 * {@link #createFunction}).
 */
public class FunctionResolver implements Mutable, SwitchFunctionFactory.EqualityFactory {
    private static final ObjList<FunctionFactoryDescriptor> CONJUNCTION;

    static {
        try {
            CONJUNCTION = new ObjList<>(new FunctionFactoryDescriptor(new AndFunctionFactory()));
        } catch (SqlException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    public static FunctionFactoryDescriptor intrinsicConjunction() {
        return CONJUNCTION.getQuick(0);
    }

    private static final boolean ASSERTIONS_ENABLED = FunctionResolver.class.desiredAssertionStatus();
    private static final int CAPTURED_ADMINISTRATIVE = 0;
    private static final int CAPTURED_NON_DETERMINISTIC = 1;
    private static final Log LOG = LogFactory.getLog(FunctionResolver.class);
    private final IntList argDistancesA = new IntList();
    private final IntList argDistancesB = new IntList();
    private final IntList argTraits = new IntList();
    private final IntList argTypes = new IntList();
    // two slots per open capture, see beginRequirementCapture(): its administrative fact, then its non-deterministic one
    private final ObjList<RequirementFact> capturedFacts = new ObjList<>();
    private final CairoConfiguration configuration;
    private final ObjList<Function> equalityArgs = new ObjList<>();
    private final Resolution equalityResolution = new Resolution();
    private final FunctionArguments functionArguments = new FunctionArguments();
    private final IntList equalityPositions = new IntList();
    // the operands an exact number's evaluation holds, one per depth of its fold, see exactDecimal()
    private final ObjList<Decimal256> exactOperands = new ObjList<>();
    private final SqlExecutionRequirements executionRequirements = new SqlExecutionRequirements();
    private final FunctionFactoryCache functionFactoryCache;
    private final Long256Impl long256Sink = new Long256Impl();
    private boolean isCursorFunctionInstantiated;
    private FunctionResolver equalityResolver;
    private int executionRequirementPosition = -1;
    private RequirementFact firstNonDeterministicCall;
    private int nonDeterministicCallIndex = -1;
    private int returnedArgumentIndex = -1;

    public FunctionResolver(CairoConfiguration configuration, FunctionFactoryCache functionFactoryCache) {
        this.configuration = configuration;
        this.functionFactoryCache = functionFactoryCache;
    }

    /**
     * Assigns {@code targetType} to an undefined bound expression: defines an indexed bind variable in
     * {@link BindVariableService} and updates its {@link BindVariableExpression}, or copies a
     * {@link FunctionExpression} (such as an empty or weak-dimensionality array) with the concrete type.
     */
    public static BoundExpression assignBoundType(
            BoundExpression expression,
            int targetType,
            PlanNodePools planNodes,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (expression instanceof BindVariableExpression parameter) {
            if (parameter.getName().charAt(0) == ':') {
                throw new UnsupportedOperationException();
            }
            final int variableIndex = bindVariableIndex(parameter.getPosition(), parameter.getName());
            final int assigned = getBindVariableService(executionContext).define(variableIndex, targetType, parameter.getPosition());
            parameter.assignDataType(assigned);
            return parameter;
        }
        if (expression instanceof FunctionExpression call) {
            final FunctionExpression typed = planNodes.functions.next().of(
                    call.getOverload(),
                    call.getArguments(),
                    call.getArgumentPositions(),
                    targetType,
                    call.getFunctionFlags(),
                    call.getPosition()
            ).setAdministrativeFact(call.getAdministrativeFact());
            typed.setOrderFacts(call.getTimestampArgumentIndex(), call.getOrderArgumentIndex(), call.isOrderIdentity());
            if (call.isPolicyPredicate()) {
                typed.markPolicyPredicate();
            }
            if (call.isSetOperation()) {
                typed.markSetOperation();
            }
            if (call.isProjectedOffset()) {
                typed.markProjectedOffset();
            }
            return typed;
        }
        throw new UnsupportedOperationException();
    }

    /**
     * The zero-based index of the indexed bind variable {@code name}, {@code $1} being 0; raises the error for a name
     * that spells no positive index.
     */
    public static int bindVariableIndex(int position, CharSequence name) throws SqlException {
        try {
            final int variableIndex = Numbers.parseInt(name, 1, name.length());
            if (variableIndex < 1) {
                throw SqlException.$(position, "invalid bind variable index [value=").put(variableIndex).put(']');
            }
            return variableIndex - 1;
        } catch (NumericException e) {
            throw SqlException.$(position, "invalid bind variable index [value=").put(name).put(']');
        }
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

        return createColumn(position, index, metadata);
    }

    @NotNull
    public static Function createColumn(int position, int index, RecordMetadata metadata) throws SqlException {
        final int columnType = metadata.getColumnType(index);
        if (ColumnType.tagOf(columnType) == ColumnType.RECORD) {
            return new RecordColumn(index, metadata.getMetadata(index));
        }
        return createColumn(position, index, columnType, ColumnType.isSymbol(columnType) && metadata.isSymbolTableStatic(index));
    }

    /**
     * Whether {@link #createColumn(int, int, int, boolean)} supports {@code columnType} directly without metadata.
     */
    public static boolean canCreateColumn(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.STRING, ColumnType.ARRAY_STRING,
                 ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE, ColumnType.SYMBOL, ColumnType.BINARY, ColumnType.DATE,
                 ColumnType.TIMESTAMP, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG,
                 ColumnType.NULL, ColumnType.LONG256, ColumnType.LONG128, ColumnType.UUID, ColumnType.IPv4,
                 ColumnType.INTERVAL, ColumnType.ARRAY, ColumnType.DECIMAL8, ColumnType.DECIMAL16,
                 ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> true;
            default -> false;
        };
    }

    @NotNull
    public static Function createColumn(int position, int index, int columnType, boolean isSymbolTableStatic) throws SqlException {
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
            case ColumnType.ARRAY_STRING -> new StrArrayColumn(index);
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE ->
                // we cannot use a pooled VarcharColumn instance, because it is not thread-safe
                    new VarcharColumn(index);
            case ColumnType.SYMBOL -> new SymbolColumn(index, isSymbolTableStatic);
            case ColumnType.BINARY -> BinColumn.newInstance(index);
            case ColumnType.DATE -> DateColumn.newInstance(index);
            case ColumnType.TIMESTAMP -> TimestampColumn.newInstance(index, columnType);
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

    public static boolean isNotEqualsOperator(CharSequence operator) {
        return Chars.equals(operator, "!=") || Chars.equals(operator, "<>");
    }

    /**
     * Whether {@code ce}, thrown by a function factory, keeps its identity: caller policy, a resource limit or the end
     * of the execution raised it, rather than a bug of the factory, see {@link SqlException#factoryFailure}.
     */
    public static boolean isPassthroughFactoryError(CairoException ce) {
        return ce.isAuthorizationError() || ce.isOutOfMemory() || ce.isInterruption() || ce.isCancellation();
    }

    public static void validateColumnType(int position, int columnType) throws SqlException {
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.STRING, ColumnType.ARRAY_STRING,
                 ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE, ColumnType.SYMBOL, ColumnType.BINARY, ColumnType.DATE,
                 ColumnType.TIMESTAMP, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                 ColumnType.GEOLONG, ColumnType.NULL, ColumnType.LONG256, ColumnType.LONG128, ColumnType.UUID,
                 ColumnType.IPv4, ColumnType.INTERVAL, ColumnType.ARRAY, ColumnType.DECIMAL8, ColumnType.DECIMAL16,
                 ColumnType.DECIMAL32, ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                 ColumnType.RECORD -> {
            }
            default -> throw SqlException.position(position)
                    .put("unsupported column type ")
                    .put(ColumnType.nameOf(columnType));
        }
    }

    /**
     * Whether constant token {@code token} spells the untyped NULL, which {@link #createConstant} builds for it: NULL or
     * NaN.
     */
    public static boolean isNullConstant(CharSequence token) {
        return isNullKeyword(token) || isNanKeyword(token);
    }

    /**
     * The conversion of argument {@code index} of a call of the overload, the one decision of the conversion of
     * temporal text, see {@link #convertTemporalText(FunctionFactoryDescriptor, TemporalTextArguments, boolean)}: text
     * that a TIMESTAMP or DATE parameter receives converts, unless the overload takes a cursor, which receives its
     * arguments as they are, see {@link #coerceArguments}. STRING, VARCHAR or SYMBOL text a comparison compares with a
     * TIMESTAMP or DATE operand, see {@link FunctionFactory#getComparedTimestampIndex}, converts to the operand's type
     * and reads as the comparison declares, see {@link FunctionFactory#getTemporalReading}, whether constant, runtime
     * constant or read on every row: the binder reads a constant in the comparison where it binds it, see
     * {@code FunctionBinder}, so a constant there is one a rewrite substitutes or a caller that records no conversion
     * passes. Runtime-constant STRING or VARCHAR text that no comparison reads converts to a TIMESTAMP or a DATE, as its
     * parameter says; such constant text converts where the call resolves, see {@link #coerceArguments}, and other text
     * through its getter.
     *
     * @param argumentType  the type of the argument
     * @param argumentFlags the flags of the argument, of which {@link BoundExpression#CONSTANT} and
     *                      {@link BoundExpression#RUNTIME_CONSTANT} decide
     * @param comparedType  the type of the argument the comparison compares it with, or {@link ColumnType#UNDEFINED}
     *                      when it compares none
     * @return the descriptor of the conversion, see {@link TemporalTextFunctionFactory#of}, or null when the factory
     * receives the argument as it is
     */
    public static @Nullable FunctionFactoryDescriptor conversionOf(FunctionFactoryDescriptor overload, int index, int argumentType,
                                                                   int argumentFlags, int comparedType) {
        if (index >= overload.getSigArgCount() || hasCursorParameter(overload)) {
            return null;
        }
        final short parameterTypeTag = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(index));
        if (parameterTypeTag != ColumnType.DATE && parameterTypeTag != ColumnType.TIMESTAMP) {
            return null;
        }
        if (ColumnType.tagOf(comparedType) == ColumnType.TIMESTAMP || comparedType == ColumnType.DATE) {
            return ColumnType.isVarcharOrString(argumentType) || ColumnType.isSymbol(argumentType)
                    ? TemporalTextFunctionFactory.of(argumentType, comparedType, overload.getFactory().getTemporalReading(index)) : null;
        }
        return (argumentFlags & BoundExpression.RUNTIME_CONSTANT) != 0 && ColumnType.isVarcharOrString(argumentType)
                ? TemporalTextFunctionFactory.of(argumentType, parameterTypeTag, null) : null;
    }

    /**
     * Converts the temporal text of the arguments of a call of the overload, each as {@link #conversionOf} decides, in
     * place of each such argument, through the policy variant of the conversion for a call an EXPIRE ROWS policy states,
     * see {@link FunctionFactory#getPolicyVariant}. The resolver converts the functions of a call it constructs this
     * way, and {@link io.questdb.griffin.plan.logical.BoundExpressionRewriter} the arguments of a call it describes, so
     * the two record the same conversions.
     *
     * @throws E the error of converting an argument, see {@link TemporalTextArguments#convertArgument}
     */
    public static <E extends Exception> void convertTemporalText(FunctionFactoryDescriptor overload, TemporalTextArguments<E> arguments,
                                                                 boolean isPolicy) throws E {
        final FunctionFactory factory = overload.getFactory();
        for (int i = 0, n = arguments.getArgumentCount(); i < n; i++) {
            final int compared = factory.getComparedTimestampIndex(i);
            assert compared < n : "comparison declares an operand it does not have";
            final int comparedType = compared >= 0 ? arguments.getArgumentType(compared) : ColumnType.UNDEFINED;
            final FunctionFactoryDescriptor conversion = conversionOf(overload, i, arguments.getArgumentType(i),
                    arguments.getArgumentFlags(i), comparedType);
            if (conversion != null) {
                arguments.convertArgument(i, isPolicy ? conversion.getPolicyVariant() : conversion,
                        TemporalTextFunctionFactory.typeOf(conversion, comparedType));
            }
        }
    }

    /**
     * Whether the arguments of a call of the overload need no conversion of temporal text, see {@link #conversionOf}: a
     * bound call records each conversion, so the call built from it receives converted text.
     */
    public static boolean isTemporalTextConverted(FunctionFactoryDescriptor overload, @Nullable ObjList<Function> args) {
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            final Function arg = args.getQuick(i);
            if (conversionOf(overload, i, arg.getType(), FunctionFlags.of(arg), comparedType(overload.getFactory(), args, i)) != null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the operator orders two values: {@code <}, {@code <=}, {@code >} or {@code >=}.
     */
    public static boolean isOrderingOperator(CharSequence operator) {
        return Chars.equals(operator, '<') || Chars.equals(operator, "<=") || Chars.equals(operator, '>') || Chars.equals(operator, ">=");
    }

    /**
     * Whether a value of {@code type} is an instant: a TIMESTAMP of either precision or a DATE.
     */
    public static boolean isTemporal(int type) {
        return ColumnType.tagOf(type) == ColumnType.TIMESTAMP || type == ColumnType.DATE;
    }

    /**
     * Whether the operator compares two values of one type: {@code =}, {@code !=}, {@code <>}, {@code <}, {@code <=},
     * {@code >} or {@code >=}.
     */
    public static boolean isTemporalComparisonOperator(CharSequence operator) {
        return Chars.equals(operator, '=') || isNotEqualsOperator(operator) || isOrderingOperator(operator);
    }

    /**
     * Returns true for the bound {@code ARRAY[]} literal, which has no element type until a function assigns it one,
     * as {@link ArrayConstant#isUntypedEmpty} does for the function built for it.
     */
    public static boolean isUntypedEmptyArrayLiteral(BoundExpression expression) {
        return expression instanceof FunctionExpression call
                && call.getArgumentCount() == 0
                && call.getOverload() != null
                && call.getOverload().getFactory() instanceof ArrayCreateFunctionFactory
                && ColumnType.decodeArrayElementType(call.getDataType()) == ColumnType.UNDEFINED;
    }

    /**
     * The value of a sub-query of one BOOLEAN column, which a predicate or a membership test reads as its one row's
     * value; null for any other expression.
     */
    public static @Nullable BoundExpression maybeWrapBooleanSubquery(BoundExpression expression, PlanNodePools planNodes) {
        final int type = scalarSubqueryType(expression);
        return ColumnType.tagOf(type) == ColumnType.BOOLEAN ? wrapScalarSubquery((CursorExpression) expression, type, planNodes) : null;
    }

    /**
     * Rejects an aggregate passed as the argument at the given index; the error releases every argument.
     */
    public static void rejectAggregateArgument(ObjList<Function> args, int index, int position) throws SqlException {
        if (args.getQuick(index) instanceof GroupByFunction) {
            final SqlException ex = SqlException.position(position).put("Aggregate function cannot be passed as an argument");
            Misc.freeObjList(args, ex);
            throw ex;
        }
    }

    /**
     * The constant TIMESTAMP text converts to for a TIMESTAMP parameter: at nanosecond precision when the text has
     * it, otherwise at the parameter's precision.
     */
    private static Function timestampConstant(CharSequence text, int sigArgType) throws NumericException {
        final int adaptiveType = ComparedInstant.getAdaptiveTimestampType(text, FunctionFactoryDescriptor.toType(sigArgType));
        return TimestampConstant.newInstance(ColumnType.getTimestampDriver(adaptiveType).parseFloorLiteral(text), adaptiveType);
    }

    /**
     * Wraps each runtime-constant argument of a call that is not itself runtime constant, so the maximal
     * runtime-constant subtree evaluates once per cursor, not per row. A call is runtime constant when every
     * argument is constant or runtime constant and at least one is runtime constant, so only the topmost node of
     * such a subtree is wrapped.
     * <p>
     * A wrapped wait for WAL progress waits as the cursor opens, whether or not a row reads it. The batch engine
     * leaves the wait in place instead, where it suspends the evaluation of the row that waits.
     */
    public void wrapRuntimeConstants(ObjList<Function> args, SqlExecutionContext executionContext) {
        if (executionContext.getQueryEngine() == QueryEngine.BATCH && executionRequirements.getLiveWalProgressPosition() >= 0) {
            return;
        }
        RuntimeConstFunction.foldBoundaryArgs(args, args.size());
    }

    /**
     * Wraps the arguments built for {@code call} as {@link #wrapRuntimeConstants(ObjList, SqlExecutionContext)} does,
     * reading each argument's constness from its bound flags instead of walking the built functions. The flags must
     * describe the built arguments, which a shared scalar subquery bound does not: its reference is runtime constant.
     */
    public static void wrapRuntimeConstants(FunctionExpression call, ObjList<Function> args, SqlExecutionContext executionContext) {
        if (hasMixedRuntimeConstants(call)) {
            final boolean isWaitInPlace = executionContext.getQueryEngine() == QueryEngine.BATCH;
            for (int i = 0, n = args.size(); i < n; i++) {
                final Function arg = args.getQuick(i);
                if (RuntimeConstFunction.isFoldable(arg, call.argumentAt(i).getFunctionFlags())
                        && !(isWaitInPlace && SqlExecutionRequirements.requiresLiveWalProgress(call.argumentAt(i)))) {
                    args.setQuick(i, RuntimeConstFunction.newInstance(arg));
                }
            }
        }
    }

    public static boolean hasMixedRuntimeConstants(FunctionExpression call) {
        if (call.getArgumentCount() < 2) {
            return false;
        }
        boolean allConstOrRuntimeConst = true;
        boolean anyRuntimeConst = false;
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            final int flags = call.argumentAt(i).getFunctionFlags();
            if ((flags & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == 0) {
                allConstOrRuntimeConst = false;
            } else if ((flags & BoundExpression.RUNTIME_CONSTANT) != 0) {
                anyRuntimeConst = true;
            }
        }
        return anyRuntimeConst && !allConstOrRuntimeConst;
    }

    /**
     * Does for a SHOW statement what {@link #createFunction} does for a function that declares the same
     * {@link SqlExecutionRequirements}, e.g. a statement that lists objects or reads their metadata declares
     * {@link SqlExecutionRequirements#DISCLOSES_OBJECTS}: checks the statement when the compile stores its result in a
     * materialized or live view, or records it for the check that runs once CREATE MATERIALIZED VIEW bound its SQL,
     * and checks it in a PIVOT IN subquery that derives an ordinary view's metadata. The compiler creates the cursor
     * of a SHOW statement directly, not through a function factory, so it reports the statement here, before it
     * creates the cursor.
     *
     * @param position         the position of the statement in the compiled SQL
     * @param statement        the statement, e.g. SHOW TABLES
     * @param requirements     the requirements of the statement, see {@link SqlExecutionRequirements}
     * @param executionContext the context of the compile
     * @throws SqlException when a stored view cannot use the statement in this position
     */
    public void addStatementRequirements(int position, CharSequence statement, int requirements, SqlExecutionContext executionContext)
            throws SqlException {
        admitRequirements(requirements, position, statement, true, executionContext);
        executionRequirements.add(requirements, getRequirementPosition(position));
    }

    /**
     * Checks execution requirements of a bound call before its factory validates arguments.
     */
    public void checkRequirementsBound(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            SqlExecutionContext executionContext
    ) throws SqlException {
        admitRequirements(overload.getFactory().getExecutionRequirements(), position, name, false, executionContext);
    }

    /**
     * Records execution requirements and non-determinism for a bound call after its factory validates arguments.
     */
    public void recordRequirementsBound(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            boolean isNonDeterministic,
            SqlExecutionContext executionContext
    ) {
        if (!executionContext.allowNonDeterministicFunctions() && isNonDeterministic) {
            RequirementFact fact = null;
            if (nonDeterministicCallIndex < 0) {
                nonDeterministicCallIndex = executionRequirements.getDeferredCount();
                fact = firstNonDeterministicCall = RequirementFact.nonDeterministic(name, position);
            }
            if (isCapturing(CAPTURED_NON_DETERMINISTIC)) {
                capture(CAPTURED_NON_DETERMINISTIC, fact != null ? fact : RequirementFact.nonDeterministic(name, position));
            }
        }
        executionRequirements.add(overload.getFactory().getExecutionRequirements(), getRequirementPosition(position));
    }

    /**
     * Begins a capture of the first call or SHOW statement this resolver admits that needs the Enterprise security
     * context of the caller, and of the first non-deterministic function it creates for a context that refuses them,
     * until {@link #endRequirementCapture} ends it; returns its mark, which the getters of the captured facts take.
     * Captures nest, and every capture sees what the captures it encloses see, so a table function reads the facts of
     * its arguments, a sub-query among them and a table function in that sub-query included, see
     * {@link TableFunctionSources}.
     */
    public int beginRequirementCapture() {
        final int mark = capturedFacts.size();
        capturedFacts.add(null);
        capturedFacts.add(null);
        return mark;
    }

    /**
     * Decides the functions and SHOW statements deferred while CREATE MATERIALIZED VIEW bound its SQL, see
     * {@link SqlExecutionRequirements#checkDeferred}.
     *
     * @throws SqlException when the materialized view may not store the result of a deferred function or statement,
     *                      or for the first non-deterministic function binding created before it
     */
    public void checkDeferred(SqlExecutionContext executionContext) throws SqlException {
        executionRequirements.checkDeferred(nonDeterministicCallIndex, firstNonDeterministicCall, executionContext);
    }

    @Override
    public void clear() {
        capturedFacts.clear();
        executionRequirements.clear();
        executionRequirementPosition = -1;
        firstNonDeterministicCall = null;
        nonDeterministicCallIndex = -1;
        isCursorFunctionInstantiated = false;
        returnedArgumentIndex = -1;
        equalityArgs.clear();
        equalityPositions.clear();
        equalityResolution.clear();
        argTypes.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        argTraits.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        argDistancesA.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        argDistancesB.clearAndTrim(Trimmable.MAX_RETAINED_CAPACITY);
        functionArguments.clear();
        if (equalityResolver != null) {
            equalityResolver.clear();
        }
    }

    /**
     * Applies the selected overload's argument coercions in place: the constant variadic check, the types of
     * untyped bind variables (a side effect on the bind variable service, in argument order), NULL substitution,
     * the conversion of constant text that a TIMESTAMP or DATE parameter no comparison reads receives, as a timestamp
     * literal, whose failure the caller's {@code timestampTextError} reports for a TIMESTAMP, and implicit casts,
     * recorded on {@code resolution}, see {@link Resolution#getConversion}. Text a comparison compares with a
     * TIMESTAMP or DATE operand stays text: the binder reads a constant there, and {@link #convertTemporalText}
     * converts any other. An operand compared with a scalar sub-query takes no implicit cast. A CASE condition, a
     * BOOLEAN context, reads a scalar BOOLEAN sub-query as BOOLEAN, as an operand of AND does. Releases the arguments
     * on failure.
     */
    public void coerceArguments(
            Resolution resolution,
            FunctionFactoryDescriptor candidateDescriptor,
            int position,
            CharSequence name,
            @Nullable @Transient ObjList<Function> args,
            @Nullable @Transient IntList argPositions,
            TimestampTextError timestampTextError,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int argCount = args == null ? 0 : args.size();
        final ObjList<FunctionFactoryDescriptor> implicitConversions = resolution.conversions;
        implicitConversions.clear();
        implicitConversions.setPos(argCount);
        final IntList undefinedVariables = argTraits;
        undefinedVariables.clear();
        // find all undefined args for the purpose of setting
        // their types when we find suitable candidate function
        for (int i = 0; i < argCount; i++) {
            if (args.getQuick(i).isUndefined()) {
                undefinedVariables.add(i);
            }
        }

        final FunctionFactory candidate = candidateDescriptor.getFactory();
        int candidateSigArgCount = candidateDescriptor.getSigArgCount();
        boolean isCandidateSigVarArgConst = false;
        if (candidateSigArgCount > 0) {
            final int lastSigArgTypeWithFlags = candidateDescriptor.getArgTypeWithFlags(candidateSigArgCount - 1);
            if (FunctionFactoryDescriptor.toTypeTag(lastSigArgTypeWithFlags) == ColumnType.VAR_ARG) {
                candidateSigArgCount--;
                isCandidateSigVarArgConst = FunctionFactoryDescriptor.isConstant(lastSigArgTypeWithFlags);
            }
        }

        try {
            if (candidateDescriptor.isCase()) {
                for (int k = 0, n = argCount - (argCount & 1); k < n; k += 2) {
                    assert argPositions != null;
                    final Function wrapped = BooleanSubQueryFunction.maybeWrap(args.getQuick(k), argPositions.getQuick(k));
                    if (wrapped != null) {
                        args.setQuick(k, wrapped);
                    }
                }
            }
            if (isCandidateSigVarArgConst) {
                for (int k = candidateSigArgCount; k < argCount; k++) {
                    Function func = args.getQuick(k);
                    if (!(func.isConstant() || func.isRuntimeConstant())) {
                        assert argPositions != null;
                        final SqlException ex = SqlException.$(argPositions.getQuick(k), "constant expected");
                        Misc.freeObjList(args, ex);
                        throw ex;
                    }
                }
            }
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
                    assert args != null;
                    args.getQuick(pos).assignType(argType, sqlExecutionContext.getBindVariableService());
                } else {
                    // in case of vararg it is possible that we have more undefined variables than args in the function descriptor,
                    // assign type to all remaining undefined variables based on the preference of the candidate function factory
                    assert argPositions != null;
                    int type = candidate.resolvePreferredVariadicType(argPositions.getQuick(pos), pos, args);
                    assert args != null;
                    args.getQuick(pos).assignType(type, sqlExecutionContext.getBindVariableService());
                }
            }

            final boolean hasCursorParameter = hasCursorParameter(candidateDescriptor);
            for (int k = 0; k < candidateSigArgCount; k++) {
                assert args != null;
                final Function arg = args.getQuick(k);
                final int sigArgType = candidateDescriptor.getArgTypeWithFlags(k);
                final short sigArgTypeTag = FunctionFactoryDescriptor.toTypeTag(sigArgType);
                final short argTypeTag = ColumnType.tagOf(arg.getType());

                if (ArrayConstant.isUntypedEmpty(arg) && FunctionFactoryDescriptor.isArray(sigArgType)) {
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
                } else if (argTypeTag == ColumnType.SYMBOL && sigArgTypeTag == ColumnType.INT) {
                    args.setQuick(k, new CastSymbolToIntFunctionFactory.Func(arg));
                    implicitConversions.setQuick(k, castConversion(CastSymbolToIntFunctionFactory.class));
                } else if ((argTypeTag == ColumnType.STRING || argTypeTag == ColumnType.SYMBOL || argTypeTag == ColumnType.VARCHAR) && arg.isConstant()
                        && !isTemporal(comparedType(candidate, args, k))) {
                    if (sigArgTypeTag == ColumnType.TIMESTAMP) {
                        final CharSequence timestampStr = arg.getStrA(null);
                        try {
                            setConvertedArg(args, k, arg, timestampConstant(timestampStr, sigArgType));
                        } catch (NumericException e) {
                            assert argPositions != null;
                            throw timestampTextError.timestampTextError(name, k, timestampStr, argPositions.getQuick(k));
                        }
                    } else if (sigArgTypeTag == ColumnType.DATE) {
                        assert argPositions != null;
                        setConvertedArg(args, k, arg, DateConstant.newInstance(parseDate(arg.getStrA(null), argPositions.getQuick(k))));
                    }
                } else if (argTypeTag == ColumnType.UUID && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastUuidToStrFunctionFactory.Func(arg));
                    implicitConversions.setQuick(k, castConversion(CastUuidToStrFunctionFactory.class));
                } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastIPv4ToStrFunctionFactory.Func(arg));
                    implicitConversions.setQuick(k, castConversion(CastIPv4ToStrFunctionFactory.class));
                } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.VARCHAR) {
                    args.setQuick(k, new CastIPv4ToVarcharFunctionFactory.Func(arg));
                    implicitConversions.setQuick(k, castConversion(CastIPv4ToVarcharFunctionFactory.class));
                } else if (argTypeTag == ColumnType.INTERVAL && sigArgTypeTag == ColumnType.STRING) {
                    args.setQuick(k, new CastIntervalToStrFunctionFactory.Func(arg));
                    implicitConversions.setQuick(k, castConversion(CastIntervalToStrFunctionFactory.class));
                } else if (argTypeTag == ColumnType.INT && sigArgTypeTag == ColumnType.DECIMAL) {
                    assert argPositions != null;
                    setConvertedArg(args, k, arg, CastIntToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext));
                    implicitConversions.setQuick(k, castConversion(CastIntToDecimalFunctionFactory.class));
                } else if (argTypeTag == ColumnType.LONG && sigArgTypeTag == ColumnType.DECIMAL) {
                    assert argPositions != null;
                    setConvertedArg(args, k, arg, CastLongToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext.getDecimal256()));
                    implicitConversions.setQuick(k, castConversion(CastLongToDecimalFunctionFactory.class));
                } else if (argTypeTag == ColumnType.SHORT && sigArgTypeTag == ColumnType.DECIMAL) {
                    assert argPositions != null;
                    setConvertedArg(args, k, arg, CastShortToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext));
                    implicitConversions.setQuick(k, castConversion(CastShortToDecimalFunctionFactory.class));
                } else if (argTypeTag == ColumnType.BYTE && sigArgTypeTag == ColumnType.DECIMAL) {
                    assert argPositions != null;
                    setConvertedArg(args, k, arg, CastByteToDecimalFunctionFactory.newInstance(argPositions.getQuick(k), arg, sqlExecutionContext));
                    implicitConversions.setQuick(k, castConversion(CastByteToDecimalFunctionFactory.class));
                } else if (sigArgTypeTag == ColumnType.LONG256) {
                    final Class<? extends FunctionFactory> widening = AbstractCastToLong256Function.widenInteger(args, k);
                    if (widening != null) {
                        implicitConversions.setQuick(k, castConversion(widening));
                    }
                }
                if (hasCursorParameter && implicitConversions.getQuick(k) != null) {
                    assert argPositions != null;
                    throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(k), arg.getType());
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
        if (!sqlExecutionContext.getWindowContext().isEmpty() && candidate.isWindow() && argCount > 0
                && ColumnType.tagOf(args.getQuick(0).getType()) == ColumnType.NULL
                && countWindowOverloads(functionFactoryCache.getOverloadList(name)) > 1) {
            final SqlException ex = SqlException.$(position, "window function ").put(name).put(" does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double");
            Misc.freeObjList(args, ex);
            throw ex;
        }
    }

    /**
     * The DECIMAL constant an {@link #isExactDouble exact number} computes in DECIMAL arithmetic, with the scale the
     * arithmetic gives and the least precision that holds the value: a literal reads as a literal spelled with the
     * {@code m} suffix reads.
     */
    private ConstantExpression exactDecimal(ConstantExpression number, PlanNodePools planNodes) throws SqlException {
        final Decimal256 value = exactOperand(0);
        exactValue(number, 0, value);
        // Decimal256 arithmetic throws rather than leave Decimals.MAX_PRECISION digits, so the loop stops by then
        int precision = Math.max(1, value.getScale());
        while (!value.comparePrecision(precision)) {
            precision++;
        }
        assert precision <= Decimals.MAX_PRECISION;
        final ConstantFunction decimal = DecimalUtil.createDecimalConstant(value, precision, value.getScale());
        try {
            return copyConstantSource(decimalConstantExpression(decimal, number.getPosition(), planNodes), number);
        } finally {
            Misc.free(decimal);
        }
    }

    private Decimal256 exactOperand(int depth) {
        while (exactOperands.size() <= depth) {
            exactOperands.add(new Decimal256());
        }
        return exactOperands.getQuick(depth);
    }

    // Writes the value of an exact number, see isExactNumber(), to sink, which is the operand of its depth. A literal
    // holds at most Decimals.MAX_PRECISION digits, so only an operation can overflow, and its error points at it.
    private void exactValue(BoundExpression expression, int depth, Decimal256 sink) throws SqlException {
        final ConstantExpression constant = (ConstantExpression) expression;
        switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE -> sink.ofLong(constant.getByteValue(), 0);
            case ColumnType.SHORT -> sink.ofLong(constant.getShortValue(), 0);
            case ColumnType.INT -> sink.ofLong(constant.getIntValue(), 0);
            case ColumnType.LONG -> sink.ofLong(constant.getLongValue(), 0);
            default -> {
                final CharSequence text = constant.getLiteralText();
                if (text != null) {
                    DecimalParser.parse(sink, text, 0, text.length(), -1, -1, false, false);
                    return;
                }
                final FunctionExpression call = constant.getSource();
                exactValue(call.argumentAt(0), depth, sink);
                if (call.getArgumentCount() == 1) {
                    sink.negate();
                    return;
                }
                final Decimal256 right = exactOperand(depth + 1);
                exactValue(call.argumentAt(1), depth + 1, right);
                try {
                    switch (call.getIntrinsicName().charAt(0)) {
                        case '+' -> sink.add(right);
                        case '-' -> sink.subtract(right);
                        default -> sink.multiply(right);
                    }
                } catch (NumericException e) {
                    throw SqlException.position(constant.getPosition()).put("decimal overflow: the exact value of the constant needs more than ")
                            .put(Decimals.MAX_PRECISION).put(" digits");
                }
            }
        }
    }

    /**
     * Applies the selected overload's argument coercions over bound expressions in place without constructing
     * {@link Function} instances. Records implicit conversions and their target types on {@code resolution}.
     */
    public void coerceArgumentsBound(
            Resolution resolution,
            FunctionFactoryDescriptor candidateDescriptor,
            int position,
            CharSequence name,
            @Nullable @Transient ObjList<BoundExpression> args,
            @Nullable @Transient IntList argPositions,
            TimestampTextError timestampTextError,
            PlanNodePools planNodes,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        final int argCount = args == null ? 0 : args.size();
        final ObjList<FunctionFactoryDescriptor> implicitConversions = resolution.conversions;
        implicitConversions.clear();
        implicitConversions.setPos(argCount);
        resolution.conversionTypes.clear();
        resolution.conversionTypes.setAll(argCount, ColumnType.UNDEFINED);
        final IntList undefinedVariables = argTraits;
        undefinedVariables.clear();
        for (int i = 0; i < argCount; i++) {
            if (args.getQuick(i).getDataType() == ColumnType.UNDEFINED) {
                undefinedVariables.add(i);
            }
        }

        final FunctionFactory candidate = candidateDescriptor.getFactory();
        int candidateSigArgCount = candidateDescriptor.getSigArgCount();
        boolean isCandidateSigVarArgConst = false;
        if (candidateSigArgCount > 0) {
            final int lastSigArgTypeWithFlags = candidateDescriptor.getArgTypeWithFlags(candidateSigArgCount - 1);
            if (FunctionFactoryDescriptor.toTypeTag(lastSigArgTypeWithFlags) == ColumnType.VAR_ARG) {
                candidateSigArgCount--;
                isCandidateSigVarArgConst = FunctionFactoryDescriptor.isConstant(lastSigArgTypeWithFlags);
            }
        }

        if (candidateDescriptor.isCase()) {
            for (int k = 0, n = argCount - (argCount & 1); k < n; k += 2) {
                final BoundExpression wrapped = maybeWrapBooleanSubquery(args.getQuick(k), planNodes);
                if (wrapped != null) {
                    args.setQuick(k, wrapped);
                }
            }
        }
        if (isCandidateSigVarArgConst) {
            for (int k = candidateSigArgCount; k < argCount; k++) {
                if (!args.getQuick(k).isConstantOrRuntimeConstant()) {
                    assert argPositions != null;
                    throw SqlException.$(argPositions.getQuick(k), "constant expected");
                }
            }
        }
        // resolve previously UNDEFINED bind variable types
        for (int i = 0, n = undefinedVariables.size(); i < n; i++) {
            final int pos = undefinedVariables.getQuick(i);
            if (pos < candidateSigArgCount) {
                final int t = candidateDescriptor.getArgTypeWithFlags(pos);
                final short sigArgType = FunctionFactoryDescriptor.toTypeTag(t);
                final int argType = FunctionFactoryDescriptor.isArray(t)
                        ? ColumnType.encodeArrayTypeWithWeakDims(sigArgType, sigArgType != ColumnType.VARCHAR)
                        : sigArgType;
                assert args != null;
                args.setQuick(pos, assignBoundType(args.getQuick(pos), argType, planNodes, sqlExecutionContext));
            } else {
                assert argPositions != null;
                final int type = candidate.resolvePreferredVariadicTypeBound(argPositions.getQuick(pos), pos, args);
                assert args != null;
                args.setQuick(pos, assignBoundType(args.getQuick(pos), type, planNodes, sqlExecutionContext));
            }
        }

        final boolean hasCursorParameter = hasCursorParameter(candidateDescriptor);
        for (int k = 0; k < candidateSigArgCount; k++) {
            assert args != null;
            final BoundExpression arg = args.getQuick(k);
            final int sigArgType = candidateDescriptor.getArgTypeWithFlags(k);
            final short sigArgTypeTag = FunctionFactoryDescriptor.toTypeTag(sigArgType);
            final short argTypeTag = ColumnType.tagOf(arg.getDataType());

            if (isUntypedEmptyArrayLiteral(arg) && FunctionFactoryDescriptor.isArray(sigArgType)) {
                final int typedArray = ColumnType.encodeArrayType(sigArgTypeTag, ColumnType.decodeArrayDimensionality(arg.getDataType()));
                args.setQuick(k, assignBoundType(arg, typedArray, planNodes, sqlExecutionContext));
            } else if (argTypeTag == ColumnType.DOUBLE && arg instanceof ConstantExpression constant && Numbers.isNull(constant.getDoubleValue())) {
                if (sigArgTypeTag == ColumnType.LONG) {
                    args.setQuick(k, copyConstantSource(planNodes.constants.next().ofLong(Numbers.LONG_NULL, arg.getPosition()), constant));
                } else if (sigArgTypeTag == ColumnType.INT) {
                    args.setQuick(k, copyConstantSource(planNodes.constants.next().ofInt(Numbers.INT_NULL, arg.getPosition()), constant));
                }
            } else if (argTypeTag == ColumnType.SYMBOL && sigArgTypeTag == ColumnType.INT) {
                recordConversion(resolution, k, castConversion(CastSymbolToIntFunctionFactory.class), ColumnType.INT);
            } else if ((argTypeTag == ColumnType.STRING || argTypeTag == ColumnType.SYMBOL || argTypeTag == ColumnType.VARCHAR)
                    && arg instanceof ConstantExpression constant
                    && !isTemporal(comparedTypeBound(candidate, args, k))) {
                if (sigArgTypeTag == ColumnType.TIMESTAMP) {
                    final CharSequence timestampStr = constant.getText();
                    try {
                        final int adaptiveType = ComparedInstant.getAdaptiveTimestampType(timestampStr, FunctionFactoryDescriptor.toType(sigArgType));
                        final long value = ColumnType.getTimestampDriver(adaptiveType).parseFloorLiteral(timestampStr);
                        args.setQuick(k, copyConstantSource(
                                planNodes.constants.next().ofTimestamp(value, adaptiveType, arg.getPosition()).withTimestampText(timestampStr),
                                constant
                        ));
                    } catch (NumericException e) {
                        assert argPositions != null;
                        throw timestampTextError.timestampTextError(name, k, timestampStr, argPositions.getQuick(k));
                    }
                } else if (sigArgTypeTag == ColumnType.DATE) {
                    assert argPositions != null;
                    final long date = parseDate(constant.getText(), argPositions.getQuick(k));
                    args.setQuick(k, copyConstantSource(planNodes.constants.next().ofDate(date, arg.getPosition()), constant));
                }
            } else if (argTypeTag == ColumnType.UUID && sigArgTypeTag == ColumnType.STRING) {
                recordConversion(resolution, k, castConversion(CastUuidToStrFunctionFactory.class), ColumnType.STRING);
            } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.STRING) {
                recordConversion(resolution, k, castConversion(CastIPv4ToStrFunctionFactory.class), ColumnType.STRING);
            } else if (argTypeTag == ColumnType.IPv4 && sigArgTypeTag == ColumnType.VARCHAR) {
                recordConversion(resolution, k, castConversion(CastIPv4ToVarcharFunctionFactory.class), ColumnType.VARCHAR);
            } else if (argTypeTag == ColumnType.INTERVAL && sigArgTypeTag == ColumnType.STRING) {
                recordConversion(resolution, k, castConversion(CastIntervalToStrFunctionFactory.class), ColumnType.STRING);
            } else if (sigArgTypeTag == ColumnType.DECIMAL && isExactDouble(arg)) {
                args.setQuick(k, exactDecimal((ConstantExpression) arg, planNodes));
            } else if (argTypeTag == ColumnType.INT && sigArgTypeTag == ColumnType.DECIMAL) {
                final int precision = arg instanceof ConstantExpression constant
                        ? Math.max(Numbers.getPrecision(constant.getIntValue()), 1)
                        : Numbers.getPrecision(Integer.MAX_VALUE);
                recordConversion(resolution, k, castConversion(CastIntToDecimalFunctionFactory.class), ColumnType.getDecimalType(precision, 0));
            } else if (argTypeTag == ColumnType.LONG && sigArgTypeTag == ColumnType.DECIMAL) {
                final int precision = arg instanceof ConstantExpression constant
                        ? Math.max(Numbers.getPrecision(constant.getLongValue()), 1)
                        : Numbers.getPrecision(Long.MAX_VALUE);
                recordConversion(resolution, k, castConversion(CastLongToDecimalFunctionFactory.class), ColumnType.getDecimalType(precision, 0));
            } else if (argTypeTag == ColumnType.SHORT && sigArgTypeTag == ColumnType.DECIMAL) {
                final int precision = arg instanceof ConstantExpression constant
                        ? Math.max(Numbers.getPrecision(constant.getShortValue()), 1)
                        : Numbers.getPrecision(Short.MAX_VALUE);
                recordConversion(resolution, k, castConversion(CastShortToDecimalFunctionFactory.class), ColumnType.getDecimalType(precision, 0));
            } else if (argTypeTag == ColumnType.BYTE && sigArgTypeTag == ColumnType.DECIMAL) {
                final int precision = arg instanceof ConstantExpression constant
                        ? Math.max(Numbers.getPrecision(constant.getByteValue()), 1)
                        : Numbers.getPrecision(Byte.MAX_VALUE);
                recordConversion(resolution, k, castConversion(CastByteToDecimalFunctionFactory.class), ColumnType.getDecimalType(precision, 0));
            } else if (sigArgTypeTag == ColumnType.LONG256) {
                final Class<? extends FunctionFactory> widening = switch (argTypeTag) {
                    case ColumnType.BYTE -> CastByteToLong256FunctionFactory.class;
                    case ColumnType.SHORT -> CastShortToLong256FunctionFactory.class;
                    case ColumnType.INT -> CastIntToLong256FunctionFactory.class;
                    case ColumnType.LONG -> CastLongToLong256FunctionFactory.class;
                    default -> null;
                };
                if (widening != null) {
                    recordConversion(resolution, k, castConversion(widening), ColumnType.LONG256);
                }
            }
            if (hasCursorParameter && implicitConversions.getQuick(k) != null) {
                assert argPositions != null;
                throw ScalarSubQueryUtils.unsupportedOperand(argPositions.getQuick(k), arg.getDataType());
            }
        }

        if (!sqlExecutionContext.getWindowContext().isEmpty() && candidate.isWindow() && argCount > 0
                && ColumnType.tagOf(args.getQuick(0).getDataType()) == ColumnType.NULL
                && countWindowOverloads(functionFactoryCache.getOverloadList(name)) > 1) {
            throw SqlException.$(position, "window function ").put(name)
                    .put(" does not support an untyped NULL argument; cast it to a concrete type, e.g. null::double");
        }
    }

    /**
     * Records policy text conversions for bound arguments of a call in an EXPIRE ROWS policy.
     */
    public void convertPolicyTextBound(
            Resolution resolution,
            FunctionFactoryDescriptor overload,
            @Nullable @Transient ObjList<BoundExpression> args
    ) {
        convertTemporalTextBound(resolution, overload, args, true);
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            if (resolution.conversions.getQuick(i) != null) {
                continue;
            }
            final BoundExpression arg = args.getQuick(i);
            final int type = policyTextTypeBound(overload, i, arg);
            if (type != ColumnType.UNDEFINED) {
                recordConversion(resolution, i, PolicyTextFunctionFactory.of(arg.getDataType()), type);
            }
        }
    }

    /**
     * Records temporal text conversions for bound arguments of a call.
     */
    public void convertTemporalTextBound(
            Resolution resolution,
            FunctionFactoryDescriptor overload,
            @Nullable @Transient ObjList<BoundExpression> args
    ) {
        convertTemporalTextBound(resolution, overload, args, false);
    }

    /**
     * Converts the temporal text of the arguments of a call of the overload, see {@link #conversionOf}, and records
     * each conversion on {@code resolution}, as {@link #coerceArguments} records an implicit cast. A caller
     * that constructs the call from bound arguments converts them before {@link #createFunction}, after
     * {@link #coerceArguments}; the binder converts after it has read the constants a comparison compares with a
     * TIMESTAMP or DATE operand. The conversion takes ownership of the argument it replaces. Releases the arguments on
     * failure.
     *
     * @throws SqlException the error of constant text that spells no value, see {@link TemporalTextFunctionFactory}
     */
    public void convertTemporalText(
            Resolution resolution,
            FunctionFactoryDescriptor overload,
            @Nullable @Transient ObjList<Function> args,
            @Transient IntList argPositions
    ) throws SqlException {
        final int count = args == null ? 0 : args.size();
        resolution.conversions.clear();
        resolution.conversions.setPos(count);
        if (count == 0) {
            return;
        }
        try {
            convertTemporalText(overload, functionArguments.of(args, argPositions, resolution.conversions), false);
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        } finally {
            functionArguments.clear();
        }
    }

    /**
     * The bind variable a {@code :name} or {@code $index} token refers to; an index parameter the service does not
     * define yet is untyped.
     */
    public Function createBindVariable(int position, CharSequence name, SqlExecutionContext executionContext) throws SqlException {
        if (name.charAt(0) != ':') {
            return createIndexedBindVariable(bindVariableIndex(position, name), position, executionContext);
        }
        return createNamedParameter(position, name, executionContext);
    }

    /**
     * Resolves the call into {@code resolution} and constructs it from arguments no binder bound: the CAST it resolves
     * to, or else the overload over the arguments, which {@link #coerceArguments} coerces and
     * {@link #convertTemporalText} converts, reporting text that spells no timestamp as {@code Invalid date}.
     */
    public Function createCall(
            Resolution resolution,
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<Function> args,
            @Nullable @Transient IntList argPositions,
            @Nullable CharSequence literal,
            int literalPosition,
            SqlExecutionContext executionContext
    ) throws SqlException {
        resolveCastOrOverload(resolution, name, position, args, argPositions, literal, literalPosition, executionContext);
        final Function cast = resolution.getCast();
        if (cast != null) {
            return cast;
        }
        final FunctionFactoryDescriptor overload = resolution.getOverload();
        coerceArguments(resolution, overload, position, name, args, argPositions, TimestampTextError.INVALID_DATE, executionContext);
        convertTemporalText(resolution, overload, args, argPositions);
        return createFunction(overload, position, name, args, argPositions, executionContext);
    }

    /**
     * The constant a SQL literal token spells, including the type constants of CAST targets.
     */
    public Function createConstant(int position, final CharSequence tok, SqlExecutionContext executionContext) throws SqlException {
        final int len = tok.length();

        if (isNullConstant(tok)) {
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
            if (columnTag == ColumnType.ARRAY && !ColumnType.isSupportedArrayElementType(ColumnType.decodeArrayElementType(columnType))) {
                throw SqlException.position(position)
                        .put("unsupported array element type [type=")
                        .put(ColumnType.nameOf(ColumnType.decodeArrayElementType(columnType)))
                        .put(']');
            }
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
            return DecimalUtil.parseDecimalConstant(position, executionContext, tok, -1, -1);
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

    /**
     * Resolves and constructs the = of the two operands, as the parser resolves it for {@code left = right}.
     * Operand ownership is transferred to the returned function on success, or released here on failure.
     */
    @Override
    public Function createEquality(Function left, int leftPosition, Function right, int rightPosition, SqlExecutionContext executionContext) throws SqlException {
        equalityArgs.clear();
        equalityArgs.add(left);
        equalityArgs.add(right);
        equalityPositions.clear();
        equalityPositions.add(leftPosition);
        equalityPositions.add(rightPosition);
        return createCall(equalityResolution, "=", rightPosition, equalityArgs, equalityPositions, null, 0, executionContext);
    }

    /**
     * Constructs a previously selected overload without parsing or resolving an expression.
     * Argument types, required constants and implicit casts must already have been resolved, see
     * {@link #coerceArguments}, and temporal text converted, see {@link #convertTemporalText}, which the binder
     * records in the bound tree and any other caller does first. The factory may modify both argument lists. Argument
     * ownership is transferred to the returned function on success, or released here on failure; callers must not
     * close the arguments separately. The argument list is cleared after a successful transfer.
     */
    public Function createFunction(
            FunctionFactoryDescriptor overload,
            int position,
            CharSequence name,
            @Transient ObjList<Function> args,
            @Transient IntList argPositions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final FunctionFactory factory = overload.getFactory();
        try {
            admitRequirements(factory.getExecutionRequirements(), position, name, false, executionContext);
        } catch (Throwable th) {
            Misc.freeObjList(args, th);
            throw th;
        }

        assert args == null || isTemporalTextConverted(overload, args) : "temporal text not converted";
        final int declaredType = ASSERTIONS_ENABLED ? declaredResultType(factory, args) : ColumnType.UNDEFINED;
        Function function;
        try {
            LOG.debug().$("call ").$safe(name)
                    .$(" -> ").$safe(factory.getSignature())
                    .$("[factory=").$(factory)
                    .I$();
            function = overload.isSwitch()
                    ? ((SwitchFunctionFactory) factory).newInstance(position, args, argPositions, configuration, equalityFactory(), executionContext)
                    : factory instanceof AbstractWindowFunctionFactory.RowsFrames
                      ? FollowingRowsFrame.newInstance(factory, position, args, argPositions, configuration, executionContext)
                      : factory.newInstance(position, args, argPositions, configuration, executionContext);
        } catch (SqlException | ImplicitCastException e) {
            // Best-effort cleanup: keep closing args even if one close() throws, and fold any
            // close failure into the original error as suppressed instead of masking it.
            Misc.freeObjList(args, e);
            throw e;
        } catch (Throwable e) {
            if (e instanceof CairoException ce && isPassthroughFactoryError(ce)) {
                // Authorization, OOM, interruption and cancellation errors come from caller policy,
                // resource limits or execution cancellation rather than a factory bug: keep their
                // identity and do not log them as internal errors.
                Misc.freeObjList(args, ce);
                throw ce;
            }
            LOG.error().$("exception in function factory: ").$(e).$();
            final SqlException ex = SqlException.factoryFailure(position, e);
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
        }
        assert declaredType == ColumnType.UNDEFINED || declaredType == function.getType() : "function type differs from the result type its factory declares";
        assert !(function instanceof GroupByFunction groupBy) || hasDeclaredEmptyGroupValue(factory, groupBy)
                : "group by function value over no rows differs from the one its factory declares";
        if (!executionContext.allowNonDeterministicFunctions() && function.isNonDeterministic()) {
            RequirementFact fact = null;
            if (nonDeterministicCallIndex < 0) {
                nonDeterministicCallIndex = executionRequirements.getDeferredCount();
                fact = firstNonDeterministicCall = RequirementFact.nonDeterministic(name, position);
            }
            if (isCapturing(CAPTURED_NON_DETERMINISTIC)) {
                capture(CAPTURED_NON_DETERMINISTIC, fact != null ? fact : RequirementFact.nonDeterministic(name, position));
            }
        }
        executionRequirements.add(factory.getExecutionRequirements(), getRequirementPosition(position));
        returnedArgumentIndex = -1;
        if (args != null) {
            for (int i = 0, n = args.size(); i < n; i++) {
                if (args.getQuick(i) == function) {
                    returnedArgumentIndex = i;
                    break;
                }
            }
            args.clear(); // To enforce that args are not used after this point
        }
        if (ColumnType.isCursor(function.getType())) {
            isCursorFunctionInstantiated = true;
        } else if (ColumnType.isArray(function.getType()) && executionContext.getQueryEngine() == QueryEngine.BATCH
                && returnedArgumentIndex < 0
                && !(function instanceof ConstantFunction) && function.isConstant() && function.extendedOps() == null) {
            return functionToConstant(function, position, true);
        }
        return function;
    }

    /**
     * Consumes the input on success or failure; a null result leaves it with the caller.
     */
    public Function createImplicitCast(int position, Function function, int toType, SqlExecutionContext executionContext) throws SqlException {
        final Function cast;
        try {
            cast = createImplicitCastOrNull(position, function, toType, executionContext);
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }
        if (cast instanceof ConstantFunction && cast != function) {
            try {
                function.close();
            } catch (Throwable th) {
                Misc.free(cast, th);
                throw th;
            }
        }
        return cast != null && cast.isConstant()
                ? functionToConstant(cast, position, executionContext.getQueryEngine() == QueryEngine.BATCH)
                : cast;
    }

    /**
     * The function of the indexed bind variable at the zero-based {@code variableIndex}, see {@link #bindVariableIndex}.
     */
    public Function createIndexedBindVariable(int variableIndex, int position, SqlExecutionContext executionContext) throws SqlException {
        Function function = getBindVariableService(executionContext).getFunction(variableIndex);
        if (function == null) {
            // bind variable is undefined
            return new IndexedParameterLinkFunction(variableIndex, ColumnType.UNDEFINED, position);
        }
        return new IndexedParameterLinkFunction(variableIndex, function.getType(), position);
    }

    /**
     * Ends the capture {@code mark} began and the captures it encloses, see {@link #beginRequirementCapture()}.
     */
    public void endRequirementCapture(int mark) {
        capturedFacts.setPos(mark);
    }

    public int enterExecutionRequirementPosition(int position) {
        final int previousPosition = executionRequirementPosition;
        if (previousPosition < 0) {
            executionRequirementPosition = position;
        }
        return previousPosition;
    }

    public boolean findNoArgFunction(CharSequence name) {
        final ObjList<FunctionFactoryDescriptor> overload = functionFactoryCache.getOverloadList(name);
        if (overload != null) {
            for (int i = 0, n = overload.size(); i < n; i++) {
                if (overload.getQuick(i).getSigArgCount() == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * The constant a constant call argument folds to; a type operand and any other argument stay as they are.
     * Releases the argument when the fold fails.
     */
    public Function foldArgument(Function function, int position) {
        return function != null && function.isConstant() && function.extendedOps() == null && !(function instanceof TypeConstant)
                ? functionToConstant(function, position) : function;
    }

    /**
     * The constant a constant expression root folds to; any other root stays as it is. Releases the root when the
     * fold fails.
     */
    public Function foldRoot(Function function, int position) {
        return function != null && function.isConstant() && function.extendedOps() == null
                ? functionToConstant(function, position) : function;
    }

    /**
     * Evaluates a constant function into a constant and closes the function. A conversion error raised by the
     * evaluation carries {@code position}, the position of the call, unless a nested call already positioned it.
     */
    public Function functionToConstant(Function function, int position) {
        return functionToConstant(function, position, false);
    }

    public boolean hasIntrinsicColumnEquality(int leftType, int rightType) {
        argTypes.clear();
        argTypes.add(leftType);
        argTypes.add(rightType);
        argTraits.clear();
        argTraits.add(0);
        argTraits.add(0);
        final FunctionFactoryDescriptor equality = OverloadResolver.resolve(functionFactoryCache.getOverloadList("="),
                argTypes, argTraits, false, false, argDistancesA, argDistancesB);
        return equality == null || equality.isEquality();
    }

    public boolean hasIntrinsicIntegerCall(CharSequence name, BoundExpression left, BoundExpression right) {
        argTypes.clear();
        argTraits.clear();
        if (left != null) {
            argTypes.add(left.getDataType());
            argTraits.add((left.getFunctionFlags() & BoundExpression.CONSTANT) != 0 ? OverloadResolver.ARG_CONSTANT : 0);
        }
        if (right != null) {
            argTypes.add(right.getDataType());
            argTraits.add((right.getFunctionFlags() & BoundExpression.CONSTANT) != 0 ? OverloadResolver.ARG_CONSTANT : 0);
        }
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList(name);
        final FunctionFactoryDescriptor overload = overloads == null ? null : OverloadResolver.resolve(overloads,
                argTypes, argTraits, false, false, argDistancesA, argDistancesB);
        return overload != null && overload.isIntrinsic();
    }

    /**
     * The first call or SHOW statement admitted since the capture {@code mark} began that needs the Enterprise
     * security context of the caller, see {@link #beginRequirementCapture()}, or null.
     */
    public @Nullable RequirementFact getCapturedAdministrativeFact(int mark) {
        return capturedFacts.getQuick(mark + CAPTURED_ADMINISTRATIVE);
    }

    /**
     * The first non-deterministic function created for a context that refuses them since the capture {@code mark}
     * began, see {@link #beginRequirementCapture()}, or null.
     */
    public @Nullable RequirementFact getCapturedNonDeterministicFact(int mark) {
        return capturedFacts.getQuick(mark + CAPTURED_NON_DETERMINISTIC);
    }

    public CairoConfiguration getConfiguration() {
        return configuration;
    }

    public SqlExecutionRequirements getExecutionRequirements() {
        return executionRequirements;
    }

    public FunctionFactoryCache getFunctionFactoryCache() {
        return functionFactoryCache;
    }

    /**
     * The first non-deterministic function created for a context that refuses them since the last {@link #clear()},
     * or null.
     */
    public @Nullable RequirementFact getFirstNonDeterministicCall() {
        return firstNonDeterministicCall;
    }

    /**
     * The index of the argument the function the last {@link #createFunction} built is, when its factory returned one
     * of its arguments, otherwise -1.
     */
    public int getReturnedArgumentIndex() {
        return returnedArgumentIndex;
    }

    /**
     * The position where the requirements of a call or SHOW statement at {@code position} surface in the compiled SQL:
     * the name of the outermost view binding entered, see {@link #enterExecutionRequirementPosition}, or the position
     * itself.
     */
    public int getRequirementPosition(int position) {
        return executionRequirementPosition > -1 ? executionRequirementPosition : position;
    }

    /**
     * Returns true when an equality overload {@code =} exists for a value of {@code leftType} and a constant of
     * {@code rightType}, without constructing any {@link Function}.
     */
    public boolean hasEqualityOverload(int leftType, int rightType) {
        final ObjList<FunctionFactoryDescriptor> overloads = functionFactoryCache.getOverloadList("=");
        if (overloads == null) {
            return false;
        }
        argTypes.clear();
        argTypes.add(leftType);
        argTypes.add(rightType);
        argTraits.clear();
        argTraits.add(0);
        argTraits.add(OverloadResolver.ARG_CONSTANT);
        return OverloadResolver.resolve(overloads, argTypes, argTraits, false, false, argDistancesA, argDistancesB) != null;
    }

    /**
     * Whether a function factory has produced a CURSOR-typed function since the last
     * {@link #resetCursorFunctionInstantiated()}. The flag is raised on the <em>instantiated</em>
     * function rather than on the factory or the name, because the same name can be either: the
     * {@code sleep} factory yields a cursor in one signature and a plain boolean in another, and only
     * the boolean one is legal in a WAL {@code UPDATE}. It is also raised wherever the function
     * stands - a FROM source, a projected column or a predicate operand all reach
     * {@code createFunction} - which is what makes the WAL {@code UPDATE} check that reads it
     * position-independent.
     * <p>
     * A sub-query written as {@code (SELECT ...)} does not raise it: that is an
     * {@link io.questdb.griffin.model.ExpressionNode#QUERY} node, not a factory call, and the tables it names are
     * visible in the model tree and checked there.
     *
     * @see SqlCompilerImpl#generateUpdate
     * @see #markCursorFunctionInstantiated()
     */
    public boolean isCursorFunctionInstantiated() {
        return isCursorFunctionInstantiated;
    }

    /**
     * Raises the same flag {@link #isCursorFunctionInstantiated()} reports for a cursor the compiler
     * builds without going through a function factory. {@code SHOW} is the case that exists:
     * {@code TableFunctionSources} constructs the factory for it directly, so nothing here would ever
     * see it.
     * The invariant the flag stands for is "the compiler materialised a cursor for this statement",
     * not "a function factory was called", and this keeps the two construction paths on the same
     * side of it.
     */
    public void markCursorFunctionInstantiated() {
        isCursorFunctionInstantiated = true;
    }

    /**
     * The type an EXPIRE ROWS policy converts argument {@code index} of a call of the overload to through
     * {@link PolicyTextFunctionFactory}, see {@link #convertPolicyTextBound}, or {@link ColumnType#UNDEFINED} when the
     * argument converts as it does outside a policy: it is no STRING, VARCHAR or SYMBOL value, it is a constant, or the
     * parameter is of a type whose getter of the text function fails on no value or that the getter does not
     * implement, as a SYMBOL function implements no DATE, FLOAT, SHORT or BYTE getter and reads any symbol as a CHAR. A
     * TIMESTAMP parameter receives text as TIMESTAMP_NS, see {@link ColumnType#getTimestampType}. An overload that takes
     * a cursor receives its arguments as they are, see {@link #coerceArguments}.
     */
    public int policyTextType(FunctionFactoryDescriptor overload, int index, Function arg) {
        return policyTextType(overload, index, arg.getType(), arg.isConstant());
    }

    public int policyTextTypeBound(FunctionFactoryDescriptor overload, int index, BoundExpression arg) {
        return policyTextType(overload, index, arg.getDataType(), arg.isConstant());
    }

    private int policyTextType(FunctionFactoryDescriptor overload, int index, int argType, boolean isConstant) {
        final boolean isSymbol = ColumnType.isSymbol(argType);
        if (isConstant || !ColumnType.isVarcharOrString(argType) && !isSymbol
                || index >= overload.getSigArgCount() || hasCursorParameter(overload)
                || FunctionFactoryDescriptor.isArray(overload.getArgTypeWithFlags(index))) {
            return ColumnType.UNDEFINED;
        }
        final short parameterType = FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(index));
        return switch (parameterType) {
            case ColumnType.TIMESTAMP -> ColumnType.getTimestampType(argType);
            case ColumnType.LONG, ColumnType.DOUBLE -> parameterType;
            case ColumnType.DATE, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.FLOAT -> isSymbol ? ColumnType.UNDEFINED : parameterType;
            default -> ColumnType.UNDEFINED;
        };
    }

    public void resetCursorFunctionInstantiated() {
        isCursorFunctionInstantiated = false;
    }

    /**
     * Resolves a CAST over bound arguments that needs no factory without constructing any {@link Function}.
     */
    public @Nullable BoundExpression resolveCastBound(
            CharSequence name,
            int position,
            @Nullable ObjList<BoundExpression> args,
            @Nullable CharSequence literal,
            int literalPosition,
            PlanNodePools planNodes,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (!SqlKeywords.isCastKeyword(name) || args == null || args.size() != 2 || !args.getQuick(1).isConstant()) {
            return null;
        }
        final BoundExpression arg0 = args.getQuick(0);
        final int fromType = arg0.getDataType();
        final int castToType = args.getQuick(1).getDataType();
        if (fromType == castToType) {
            return arg0;
        }
        if (ColumnType.isArrayWithWeakDims(fromType) && arg0 instanceof ColumnExpression) {
            return null;
        }

        if (arg0 instanceof ConstantExpression constant && constant.isNull() && ColumnType.isSymbolOrStringOrVarchar(castToType)) {
            return planNodes.constants.next().ofNullOfType(castToType, position)
                    .markLiteral(null)
                    .withAdministrativeFact(constant.getAdministrativeFact());
        }

        if (literal != null && ColumnType.isDecimal(castToType) && (fromType == ColumnType.DOUBLE || fromType == ColumnType.FLOAT)) {
            final ConstantFunction decimalConst = DecimalUtil.parseDecimalConstant(literalPosition, sqlExecutionContext, literal,
                    ColumnType.getDecimalPrecision(castToType), ColumnType.getDecimalScale(castToType));
            try {
                return decimalConstantExpression(decimalConst, position, planNodes).markLiteral(null);
            } finally {
                Misc.free(decimalConst);
            }
        }

        if (ColumnType.isUndefined(fromType)) {
            final int assignType = switch (ColumnType.tagOf(castToType)) {
                case ColumnType.VARCHAR, ColumnType.STRING, ColumnType.CHAR -> ColumnType.STRING;
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                     ColumnType.DOUBLE -> ColumnType.DOUBLE;
                case ColumnType.ARRAY, ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                     ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> castToType;
                default -> ColumnType.UNDEFINED;
            };
            if (assignType != ColumnType.UNDEFINED) {
                final BoundExpression assigned = assignBoundType(arg0, assignType, planNodes, sqlExecutionContext);
                args.setQuick(0, assigned);
                if (assignType == castToType) {
                    return assigned;
                }
            }
        }
        return null;
    }

    /**
     * Resolves a call over bound arguments into {@code resolution} without constructing any {@link Function}.
     */
    public Resolution resolveCastOrOverloadBound(
            Resolution resolution,
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<BoundExpression> args,
            @Nullable @Transient IntList argPositions,
            @Nullable CharSequence literal,
            int literalPosition,
            @Nullable BoundExpression symbol,
            boolean isSymbolTableStatic,
            PlanNodePools planNodes,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        resolution.clear();
        FunctionFactoryDescriptor overload;
        do {
            final BoundExpression cast = resolveCastBound(name, position, args, literal, literalPosition, planNodes, sqlExecutionContext);
            if (cast != null) {
                resolution.boundCast = cast;
                return resolution;
            }
            if (symbol != null) {
                assert args != null && args.size() > 0 : "the text of a SYMBOL is the first argument";
                overload = selectSymbolOverloadBound(name, args, symbol, isSymbolTableStatic, sqlExecutionContext);
                if (overload != null) {
                    resolution.overload = overload;
                    return resolution;
                }
            }
            overload = selectOverloadBound(name, position, args, argPositions, planNodes, sqlExecutionContext);
        } while (overload == null);
        resolution.overload = overload;
        return resolution;
    }

    /**
     * Selects the overload of the named function for bound arguments without constructing any {@link Function}.
     */
    public @Nullable FunctionFactoryDescriptor selectOverloadBound(
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<BoundExpression> args,
            @Nullable @Transient IntList argPositions,
            PlanNodePools planNodes,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return selectOverloadBound(name, position, args, argPositions, planNodes, sqlExecutionContext, functionFactoryCache.getOverloadList(name));
    }

    public FunctionFactoryDescriptor selectConjunctionBound(
            int position,
            @Nullable @Transient ObjList<BoundExpression> args,
            @Nullable @Transient IntList argPositions,
            PlanNodePools planNodes,
            SqlExecutionContext executionContext
    ) throws SqlException {
        FunctionFactoryDescriptor overload;
        do {
            overload = selectOverloadBound("and", position, args, argPositions, planNodes, executionContext, CONJUNCTION);
        } while (overload == null);
        return overload;
    }

    private @Nullable FunctionFactoryDescriptor selectOverloadBound(
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<BoundExpression> args,
            @Nullable @Transient IntList argPositions,
            PlanNodePools planNodes,
            SqlExecutionContext sqlExecutionContext,
            @Nullable ObjList<FunctionFactoryDescriptor> overload
    ) throws SqlException {
        if (overload == null) {
            throw invalidFunctionBound(name, position, args);
        }

        final int argCount = args == null ? 0 : args.size();
        final boolean isWindowContext = !sqlExecutionContext.getWindowContext().isEmpty();
        final FunctionFactoryDescriptor candidateDescriptor = matchOverloadBound(name, overload, args, isWindowContext);
        if (candidateDescriptor != null) {
            return candidateDescriptor;
        }

        boolean isCoerced = false;
        // IN reads the rows of a sub-query as a set, never as a scalar of any type but BOOLEAN, as it always has
        final boolean isMembership = SqlKeywords.isInKeyword(name);
        for (int i = 0; i < argCount; i++) {
            final BoundExpression argument = args.getQuick(i);
            final BoundExpression wrapped = isMembership ? maybeWrapBooleanSubquery(argument, planNodes) : maybeWrapScalarSubquery(argument, planNodes);
            if (wrapped != null) {
                args.setQuick(i, wrapped);
                isCoerced = true;
            }
        }
        if (isCoerced) {
            return null;
        }

        FunctionFactoryDescriptor expectedDescriptor = null;
        if (overload.size() == 1) {
            expectedDescriptor = overload.getQuick(0);
        } else {
            FunctionFactoryDescriptor contextMatch = null;
            int contextMatchCount = 0;
            for (int i = 0, n = overload.size(); i < n; i++) {
                final FunctionFactoryDescriptor d = overload.getQuick(i);
                if (isWindowContext == d.getFactory().isWindow()) {
                    contextMatch = d;
                    contextMatchCount++;
                }
            }
            if (contextMatchCount == 1) {
                expectedDescriptor = contextMatch;
            }
        }
        throw invalidArgumentBound(name, position, args, argPositions, expectedDescriptor);
    }

    /**
     * Resolves a CAST that needs no factory: one to the argument's own type returns the argument, one of a NULL
     * constant to a text type returns that type's NULL, and one of a floating-point literal, spelled {@code literal},
     * to DECIMAL returns the exact DECIMAL constant. An untyped
     * bind variable CAST to a text, numeric, array or DECIMAL type takes a default type first, so it does not take
     * whatever the first CAST overload accepts; when that type is the target, the argument is returned. Returns null
     * when the call is not such a CAST. Argument ownership stays with the caller.
     */
    public Function resolveCast(
            CharSequence name,
            @Nullable ObjList<Function> args,
            @Nullable CharSequence literal,
            int literalPosition,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (!SqlKeywords.isCastKeyword(name) || args == null || args.size() != 2 || !args.getQuick(1).isConstant()) {
            return null;
        }
        final Function arg0 = args.getQuick(0);
        final int fromType = arg0.getType();
        final int castToType = args.getQuick(1).getType();
        if (fromType == castToType) {
            return arg0;
        }
        if (ColumnType.isArrayWithWeakDims(fromType) && arg0 instanceof ColumnFunction) {
            return null;
        }

        // A NULL constant casts to a NULL string, as a NULL value does at runtime. The casts to text fold a constant
        // by formatting it, which would turn the NULL into its sentinel's text, such as 'NaN'.
        if (arg0.isConstant() && arg0.isNullConstant() && ColumnType.isSymbolOrStringOrVarchar(castToType)) {
            return Constants.getNullConstant(castToType);
        }

        // We manually handle the float/double to decimal cast here to avoid precision loss
        if (literal != null && ColumnType.isDecimal(castToType) && (fromType == ColumnType.DOUBLE || fromType == ColumnType.FLOAT)) {
            return DecimalUtil.parseDecimalConstant(literalPosition, sqlExecutionContext, literal,
                    ColumnType.getDecimalPrecision(castToType), ColumnType.getDecimalScale(castToType));
        }

        // If a bind variable of unknown type appears inside a cast expression, we should
        // assign a default type to it. Otherwise, since casting is a heavily overloaded
        // operation (can cast lots of things to a string/number), we'll end up picking
        // whatever happens to be the first cast function in the traversal order, and force
        // the bind variable to that type. This will then fail when an actual value is bound
        // to the variable, and it's most likely not that arbitrary type.
        if (ColumnType.isUndefined(fromType)) {
            final int assignType = switch (ColumnType.tagOf(castToType)) {
                case ColumnType.VARCHAR, ColumnType.STRING, ColumnType.CHAR -> ColumnType.STRING;
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                     ColumnType.DOUBLE -> ColumnType.DOUBLE;
                case ColumnType.ARRAY, ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                     ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> castToType;
                default -> ColumnType.UNDEFINED;
            };
            if (assignType != ColumnType.UNDEFINED) {
                arg0.assignType(assignType, sqlExecutionContext.getBindVariableService());
                if (assignType == castToType) {
                    return arg0;
                }
            }
        }
        return null;
    }

    /**
     * Resolves the call into {@code resolution}, which it returns: to a CAST that needs no factory
     * ({@link #resolveCast}), see {@link Resolution#getCast}, or else to the overload {@link #selectOverload} selects,
     * see {@link Resolution#getOverload}; resolves again when the selection wraps a sub-query argument as BOOLEAN.
     */
    public Resolution resolveCastOrOverload(
            Resolution resolution,
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<Function> args,
            @Nullable @Transient IntList argPositions,
            @Nullable CharSequence literal,
            int literalPosition,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        resolution.clear();
        FunctionFactoryDescriptor overload;
        do {
            final Function cast = resolveCast(name, args, literal, literalPosition, sqlExecutionContext);
            if (cast != null) {
                resolution.cast = cast;
                return resolution;
            }
            overload = selectOverload(name, position, args, argPositions, sqlExecutionContext);
        } while (overload == null);
        resolution.overload = overload;
        return resolution;
    }

    public void restoreExecutionRequirementPosition(int position) {
        executionRequirementPosition = position;
    }

    /**
     * Selects the overload of the named function the argument types and constness match best. When none matches
     * and an argument is a sub-query, which may be a scalar BOOLEAN sub-query in boolean context
     * (e.g. {@code a and (select b from x)}), wraps such arguments as BOOLEAN and returns null: the caller resolves
     * the call again, which cannot recur since no argument is a sub-query any more. Releases the arguments when it
     * reports that no overload matches.
     */
    public FunctionFactoryDescriptor selectOverload(
            CharSequence name,
            int position,
            @Nullable @Transient ObjList<Function> args,
            @Nullable @Transient IntList argPositions,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return selectOverload(name, position, args, argPositions, sqlExecutionContext, functionFactoryCache.getOverloadList(name));
    }

    public FunctionFactoryDescriptor selectConjunction(int position, ObjList<Function> args, IntList argPositions, SqlExecutionContext executionContext) throws SqlException {
        FunctionFactoryDescriptor overload;
        do {
            overload = selectOverload("and", position, args, argPositions, executionContext, CONJUNCTION);
        } while (overload == null);
        return overload;
    }

    private FunctionFactoryDescriptor selectOverload(
            CharSequence name,
            int position,
            @Nullable ObjList<Function> args,
            @Nullable IntList argPositions,
            SqlExecutionContext sqlExecutionContext,
            @Nullable ObjList<FunctionFactoryDescriptor> overload
    ) throws SqlException {
        if (overload == null) {
            throw invalidFunction(name, position, args);
        }

        final int argCount = args == null ? 0 : args.size();
        final boolean isWindowContext = !sqlExecutionContext.getWindowContext().isEmpty();
        final FunctionFactoryDescriptor candidateDescriptor = matchOverload(name, overload, args, isWindowContext);
        if (candidateDescriptor != null) {
            return candidateDescriptor;
        }

        boolean isCoerced = false;
        for (int i = 0; i < argCount; i++) {
            assert argPositions != null;
            final Function wrapped = BooleanSubQueryFunction.maybeWrap(args.getQuick(i), argPositions.getQuick(i));
            if (wrapped != null) {
                args.setQuick(i, wrapped);
                isCoerced = true;
            }
        }
        if (isCoerced) {
            return null;
        }

        // find the best descriptor for a helpful error message
        FunctionFactoryDescriptor expectedDescriptor = null;
        if (overload.size() == 1) {
            expectedDescriptor = overload.getQuick(0);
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
                expectedDescriptor = contextMatch;
            }
        }
        throw invalidArgument(name, position, args, argPositions, expectedDescriptor);
    }

    /**
     * The overload of the named function the argument types and constness match best, see {@link OverloadResolver},
     * or null when none matches.
     */
    private @Nullable FunctionFactoryDescriptor matchOverload(
            CharSequence name,
            ObjList<FunctionFactoryDescriptor> overload,
            @Nullable @Transient ObjList<Function> args,
            boolean isWindowContext
    ) {
        final int argCount = args == null ? 0 : args.size();
        final boolean isOrdering = argCount == 2 && isOrderingOperator(name);
        argTypes.clear();
        argTraits.clear();
        for (int i = 0; i < argCount; i++) {
            final Function arg = args.getQuick(i);
            final int type = arg.getType();
            final boolean isConstant = arg.isConstant();
            argTypes.add(type);
            argTraits.add((isConstant ? OverloadResolver.ARG_CONSTANT : 0)
                    | (arg == CharTypeConstant.INSTANCE ? OverloadResolver.ARG_CHAR_TYPE : 0)
                    | (isOrdering && isConstant && isNullCharOrderedAgainstNullOrChar(arg, args.getQuick(1 - i))
                    ? OverloadResolver.ARG_NULL_CHAR_ORDERED : 0)
                    | (ArrayConstant.isUntypedEmpty(arg) ? OverloadResolver.ARG_UNTYPED_EMPTY_ARRAY : 0)
                    | (isConstant && isMultiCharText(arg, type) ? OverloadResolver.ARG_MULTI_CHAR : 0));
        }
        return OverloadResolver.resolve(overload, argTypes, argTraits, SqlKeywords.isCastKeyword(name), isWindowContext, argDistancesA, argDistancesB);
    }

    private @Nullable FunctionFactoryDescriptor matchOverloadBound(
            CharSequence name,
            ObjList<FunctionFactoryDescriptor> overload,
            @Nullable @Transient ObjList<BoundExpression> args,
            boolean isWindowContext
    ) {
        final int argCount = args == null ? 0 : args.size();
        final boolean isOrdering = argCount == 2 && isOrderingOperator(name);
        argTypes.clear();
        argTraits.clear();
        for (int i = 0; i < argCount; i++) {
            final BoundExpression arg = args.getQuick(i);
            final int type = arg.getDataType();
            final boolean isConstant = arg.isConstant();
            argTypes.add(type);
            argTraits.add((isConstant ? OverloadResolver.ARG_CONSTANT : 0)
                    | (arg instanceof TypeExpression && type == ColumnType.CHAR ? OverloadResolver.ARG_CHAR_TYPE : 0)
                    | (isOrdering && isConstant && isNullCharOrderedAgainstNullOrCharBound(arg, args.getQuick(1 - i))
                    ? OverloadResolver.ARG_NULL_CHAR_ORDERED : 0)
                    | (isUntypedEmptyArrayLiteral(arg) ? OverloadResolver.ARG_UNTYPED_EMPTY_ARRAY : 0)
                    | (isMultiCharTextConstant(arg) ? OverloadResolver.ARG_MULTI_CHAR : 0)
                    | (isExactDouble(arg) ? OverloadResolver.ARG_EXACT_NUMBER : 0));
        }
        return OverloadResolver.resolve(overload, argTypes, argTraits, SqlKeywords.isCastKeyword(name), isWindowContext, argDistancesA, argDistancesB);
    }

    // Selects the overload over the SYMBOL in place of its text, args[0], when the overload reads the SYMBOL as its
    // text and returns the type the text's own overload returns, so that the call keeps its value and its type; null
    // otherwise, with args as they were.
    private @Nullable FunctionFactoryDescriptor selectSymbolOverloadBound(
            CharSequence name,
            @Transient ObjList<BoundExpression> args,
            BoundExpression symbol,
            boolean isSymbolTableStatic,
            SqlExecutionContext sqlExecutionContext
    ) {
        final ObjList<FunctionFactoryDescriptor> overload = functionFactoryCache.getOverloadList(name);
        if (overload == null) {
            return null;
        }
        final boolean isWindowContext = !sqlExecutionContext.getWindowContext().isEmpty();
        final FunctionFactoryDescriptor textOverload = matchOverloadBound(name, overload, args, isWindowContext);
        if (textOverload == null) {
            return null;
        }
        // matchOverloadBound() leaves the types of the arguments it matched in argTypes
        final int textResultType = textOverload.getFactory().getResultType(argTypes);
        if (textResultType == ColumnType.UNDEFINED) {
            return null;
        }
        final BoundExpression text = args.getQuick(0);
        args.setQuick(0, symbol);
        final FunctionFactoryDescriptor candidate = matchOverloadBound(name, overload, args, isWindowContext);
        if (
                candidate != null
                        && candidate.getFactory().getSymbolReadBound(args).isText(isSymbolTableStatic)
                        && candidate.getFactory().getResultType(argTypes) == textResultType
        ) {
            return candidate;
        }
        args.setQuick(0, text);
        return null;
    }

    private static int comparedTypeBound(FunctionFactory factory, ObjList<BoundExpression> args, int index) {
        final int compared = factory.getComparedTimestampIndex(index);
        assert compared < args.size() : "comparison declares an operand it does not have";
        return compared >= 0 ? args.getQuick(compared).getDataType() : ColumnType.UNDEFINED;
    }

    private static ConstantExpression copyConstantSource(ConstantExpression target, ConstantExpression original) {
        target.withAdministrativeFact(original.getAdministrativeFact());
        return original.isLiteral() ? target.markLiteral(original.getSource()) : target.withSource(original.getSource());
    }

    private static ConstantExpression decimalConstantExpression(ConstantFunction decimalConst, int position, PlanNodePools planNodes) {
        final int decimalType = decimalConst.getType();
        return switch (ColumnType.tagOf(decimalType)) {
            case ColumnType.DECIMAL8 ->
                    planNodes.constants.next().ofDecimal(decimalType, 0, 0, 0, decimalConst.getDecimal8(null), position);
            case ColumnType.DECIMAL16 ->
                    planNodes.constants.next().ofDecimal(decimalType, 0, 0, 0, decimalConst.getDecimal16(null), position);
            case ColumnType.DECIMAL32 ->
                    planNodes.constants.next().ofDecimal(decimalType, 0, 0, 0, decimalConst.getDecimal32(null), position);
            case ColumnType.DECIMAL64 ->
                    planNodes.constants.next().ofDecimal(decimalType, 0, 0, 0, decimalConst.getDecimal64(null), position);
            case ColumnType.DECIMAL128 -> {
                final Decimal128 d128 = Misc.getThreadLocalDecimal128();
                decimalConst.getDecimal128(null, d128);
                yield planNodes.constants.next().ofDecimal(decimalType, 0, 0, d128.getHigh(), d128.getLow(), position);
            }
            case ColumnType.DECIMAL256 -> {
                final Decimal256 d256 = Misc.getThreadLocalDecimal256();
                decimalConst.getDecimal256(null, d256);
                yield planNodes.constants.next().ofDecimal(decimalType, d256.getHh(), d256.getHl(), d256.getLh(), d256.getLl(), position);
            }
            default ->
                    throw new IllegalStateException("unexpected decimal constant type: " + ColumnType.nameOf(decimalType));
        };
    }

    /**
     * Whether the argument is an exact number: a DOUBLE literal spelled as a plain decimal number, such as
     * {@code 0.05}, or a DOUBLE constant folded from exact numbers and integer constants with {@code +}, {@code -} and
     * {@code *}, such as {@code 0.06 - 0.01} or {@code -100.00}. SQL reads an exact number as exact, so where it meets a
     * DECIMAL it reads as the DECIMAL its spelling computes, see {@link #exactDecimal}, not as the double the fold
     * computed. A literal with an exponent, such as {@code 1e2}, is approximate and stays a DOUBLE, as does a quotient.
     */
    private static boolean isExactDouble(BoundExpression arg) {
        return arg instanceof ConstantExpression constant && ColumnType.tagOf(constant.getDataType()) == ColumnType.DOUBLE
                && isExactNumber(constant);
    }

    // a fold computes over constants, except that NULL propagation folds a call that reads a column, such as
    // i - NULL::DOUBLE, whose column is no exact number
    private static boolean isExactNumber(BoundExpression expression) {
        if (!(expression instanceof ConstantExpression constant)) {
            return false;
        }
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> !constant.isNull();
            case ColumnType.DOUBLE -> {
                final CharSequence text = constant.getLiteralText();
                if (text != null) {
                    yield isExactNumericText(text);
                }
                yield constant.getSource() != null && isExactArithmetic(constant.getSource());
            }
            default -> false;
        };
    }

    // a fold of exact numbers that DECIMAL arithmetic computes exactly
    private static boolean isExactArithmetic(FunctionExpression call) {
        final CharSequence name = call.getIntrinsicName();
        return switch (call.getArgumentCount()) {
            case 1 -> Chars.equals(name, '-') && isExactNumber(call.argumentAt(0));
            case 2 -> (Chars.equals(name, '+') || Chars.equals(name, '-') || Chars.equals(name, '*'))
                    && isExactNumber(call.argumentAt(0)) && isExactNumber(call.argumentAt(1));
            default -> false;
        };
    }

    // The lexer spells a DOUBLE literal with digits, at most one point and possibly an exponent or a suffix; a
    // spelling of digits and a point is exact.
    private static boolean isExactNumericText(CharSequence text) {
        int digits = 0;
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (c >= '0' && c <= '9') {
                digits++;
            } else if (c != '.') {
                return false;
            }
        }
        return digits <= Decimals.MAX_PRECISION;
    }

    private static boolean isMultiCharTextConstant(BoundExpression arg) {
        if (!(arg instanceof ConstantExpression constant)) {
            return false;
        }
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.STRING -> constant.getStrValue() != null && constant.getStrValue().length() > 1;
            case ColumnType.VARCHAR -> !isOneCharText(constant.getVarcharValue());
            default -> false;
        };
    }

    private static boolean isNullCharOrderedAgainstNullOrCharBound(BoundExpression arg, BoundExpression other) {
        if (!(arg instanceof ConstantExpression constant)
                || ColumnType.tagOf(constant.getDataType()) != ColumnType.CHAR
                || constant.getCharValue() != Numbers.CHAR_NULL) {
            return false;
        }
        final int otherType = other.getDataType();
        return otherType == ColumnType.NULL || otherType == ColumnType.CHAR;
    }

    // True when an implicit cast of the VARCHAR text to CHAR succeeds, as SqlUtil.parseVarcharAsChar() reads it.
    private static boolean isOneCharText(@Nullable Utf8Sequence text) {
        try {
            SqlUtil.parseVarcharAsChar(text);
            return true;
        } catch (NumericException e) {
            return false;
        }
    }

    /**
     * The value of a sub-query of one column whose type has a scalar reading, BOOLEAN or DECIMAL, which an argument
     * reads when no overload takes the cursor itself, see {@link #scalarSubqueryType}; null for any other argument.
     */
    private static @Nullable BoundExpression maybeWrapScalarSubquery(BoundExpression expression, PlanNodePools planNodes) {
        final int type = scalarSubqueryType(expression);
        return ColumnType.tagOf(type) == ColumnType.BOOLEAN || ColumnType.isDecimal(type)
                ? wrapScalarSubquery((CursorExpression) expression, type, planNodes) : null;
    }

    /**
     * The type of the one column of the sub-query {@code expression} when it is an unread cursor of one column, which
     * a scalar reading of the sub-query has; {@link ColumnType#UNDEFINED} for any other expression.
     */
    private static int scalarSubqueryType(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor && ColumnType.isCursor(cursor.getDataType())) {
            final OutputSchema output = cursor.getPlan().getOutput();
            if (output.getColumnCount() == 1) {
                return output.getColumnType(0);
            }
        }
        return ColumnType.UNDEFINED;
    }

    private static BoundExpression wrapScalarSubquery(CursorExpression cursor, int type, PlanNodePools planNodes) {
        return planNodes.cursors.next().ofScalar(
                cursor,
                type,
                BoundExpression.RUNTIME_CONSTANT
                        | BoundExpression.SCALAR_SUBQUERY
                        | (cursor.getFunctionFlags() & (BoundExpression.STABLE_WITHIN_EXECUTION | BoundExpression.NON_DETERMINISTIC))
        );
    }

    private static void recordConversion(Resolution resolution, int index, FunctionFactoryDescriptor conversion, int targetType) {
        resolution.conversions.setQuick(index, conversion);
        resolution.conversionTypes.setQuick(index, targetType);
    }

    private static SqlException invalidArgumentBound(
            CharSequence name,
            int position,
            @Nullable ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            FunctionFactoryDescriptor descriptor
    ) {
        final SqlException ex = SqlException.position(position);
        if (descriptor != null) {
            if (args != null) {
                if (args.size() != descriptor.getSigArgCount()) {
                    ex.put("wrong number of arguments for function `").put(name)
                            .put("`; expected: ").put(descriptor.getSigArgCount())
                            .put(", provided: ").put(args.size());
                } else if (args.size() == 2) {
                    ex.put("expression type mismatch,");
                    for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                        final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                        final int expectedType = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        final int actualType = args.getQuick(i).getDataType();
                        final boolean isExpectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final boolean isActualConstant = args.getQuick(i).isConstant();

                        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
                            if (ColumnType.isArray(actualType)
                                    && expectedType == ColumnType.decodeArrayElementType(actualType)
                                    && (!isExpectedConstant || isActualConstant)) {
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
                            if (expectedType != actualType || (isExpectedConstant && !isActualConstant)) {
                                handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                                break;
                            }
                        }
                    }
                } else {
                    ex.put("argument type mismatch for function `").put(name).put('`');
                    for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                        final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                        final int expectedType = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        final boolean isExpectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final int actualType = args.getQuick(i).getDataType();
                        final boolean isActualConstant = args.getQuick(i).isConstant();

                        if (expectedType != actualType || (isExpectedConstant && !isActualConstant)) {
                            ex.put(" at #").put(i + 1);
                            handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                        }
                    }
                }
                return ex;
            }

            ex.put("function `");
            ex.put(name);
            ex.put("` requires arguments: ");
            ex.put(name);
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

        final OperatorExpression op = OperatorExpression.getRegistry().getOperatorDefinition(name);
        if (op == null) {
            if (args != null) {
                ex.put("there is no matching function `").put(name).put("` with the argument types: (");
                for (int i = 0, n = args.size(); i < n; i++) {
                    if (i > 0) {
                        ex.put(", ");
                    }
                    putArgTypeBound(args, i, ex);
                }
                ex.put(')');
            } else {
                ex.put("function `").put(name).put("` requires arguments");
            }
            return ex;
        }

        if (args != null && args.size() == 2) {
            ex.put("there is no matching operator `").put(name).put("` with the argument types: ");
            putArgTypeBound(args, 0, ex);
            ex.put(' ');
            ex.put(name);
            ex.put(' ');
            putArgTypeBound(args, 1, ex);
            return ex;
        }

        assert args != null;

        ex.put("there is no matching operator `").put(name).put("` with the argument type: ");
        putArgTypeBound(args, 0, ex);
        return ex;
    }

    private static SqlException invalidFunctionBound(CharSequence name, int position, @Nullable ObjList<BoundExpression> args) {
        if (isUnnestKeyword(name)) {
            return SqlException.position(position)
                    .put("UNNEST cannot be used as an expression; use it in the FROM clause");
        }
        final SqlException ex = SqlException.position(position);
        ex.put("unknown function name");
        ex.put(": ");
        ex.put(name);
        ex.put('(');
        if (args != null) {
            for (int i = 0, n = args.size(); i < n; i++) {
                if (i > 0) {
                    ex.put(',');
                }
                ex.put(ColumnType.nameOf(args.getQuick(i).getDataType()));
            }
        }
        ex.put(')');
        return ex;
    }

    private static void putArgTypeBound(ObjList<BoundExpression> args, int i, SqlException ex) {
        ex.put(ColumnType.nameOf(args.getQuick(i).getDataType()));
    }

    private void convertTemporalTextBound(
            Resolution resolution,
            FunctionFactoryDescriptor overload,
            @Nullable @Transient ObjList<BoundExpression> args,
            boolean isPolicy
    ) {
        final int count = args == null ? 0 : args.size();
        resolution.conversions.clear();
        resolution.conversions.setPos(count);
        resolution.conversionTypes.clear();
        resolution.conversionTypes.setAll(count, ColumnType.UNDEFINED);
        if (count == 0) {
            return;
        }
        final FunctionFactory factory = overload.getFactory();
        for (int i = 0; i < count; i++) {
            final int compared = factory.getComparedTimestampIndex(i);
            assert compared < count : "comparison declares an operand it does not have";
            final int comparedType = compared >= 0 ? args.getQuick(compared).getDataType() : ColumnType.UNDEFINED;
            final BoundExpression arg = args.getQuick(i);
            final FunctionFactoryDescriptor conversion = conversionOf(overload, i, arg.getDataType(), arg.getFunctionFlags(), comparedType);
            if (conversion != null) {
                recordConversion(resolution, i, isPolicy ? conversion.getPolicyVariant() : conversion,
                        TemporalTextFunctionFactory.typeOf(conversion, comparedType));
            }
        }
    }

    private static int comparedType(FunctionFactory factory, ObjList<Function> args, int index) {
        final int compared = factory.getComparedTimestampIndex(index);
        assert compared < args.size() : "comparison declares an operand it does not have";
        return compared >= 0 ? args.getQuick(compared).getType() : ColumnType.UNDEFINED;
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
    private static Function createDecimalTypeConstant(CharSequence tok, int len, int position) throws SqlException {
        // A decimal type is of the format DECIMAL[_p[_s]], to this point we have only validated `DECIMAL_`.
        int precision;
        int scale = 0;
        if (tok instanceof GenericLexer.FloatingSequencePair pair) {
            precision = DecimalUtil.parsePrecision(position, pair.cs1, 0, pair.cs1.length());
        } else if (tok instanceof GenericLexer.FloatingSequenceTriple triple) {
            precision = DecimalUtil.parsePrecision(position, triple.cs1, 0, triple.cs1.length());
            scale = DecimalUtil.parseScale(position, triple.cs2, 0, triple.cs2.length());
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

    @NotNull
    private static BindVariableService getBindVariableService(SqlExecutionContext executionContext) throws SqlException {
        final BindVariableService bindVariableService = executionContext.getBindVariableService();
        if (bindVariableService == null) {
            throw SqlException.$(0, "bind variable service is not provided");
        }
        return bindVariableService;
    }

    private static void handleExpectedAndActual(@Transient IntList argPositions, SqlException ex, int i, int expectedType, int actualType) {
        ex.put(" expected: ").put(ColumnType.nameOf(expectedType));
        if (expectedType == actualType) {
            ex.put(" constant");
        }
        ex.put(", actual: ").put(ColumnType.nameOf(actualType));
        ex.setPosition(argPositions.getQuick(i));
    }

    private static boolean hasCursorParameter(FunctionFactoryDescriptor overload) {
        for (int i = 0, n = overload.getSigArgCount(); i < n; i++) {
            if (FunctionFactoryDescriptor.toTypeTag(overload.getArgTypeWithFlags(i)) == ColumnType.CURSOR) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasDeclaredEmptyGroupValue(FunctionFactory factory, GroupByFunction function) {
        final short typeTag = ColumnType.tagOf(function.getType());
        return switch (factory.getEmptyGroupValue()) {
            case NULL -> !function.hasNonNullEmptyValue();
            case ZERO ->
                    function.hasNonNullEmptyValue() && (typeTag == ColumnType.LONG || typeTag == ColumnType.DOUBLE);
            case TRUE -> function.hasNonNullEmptyValue() && typeTag == ColumnType.BOOLEAN;
        };
    }

    // STRING ordering reads NULL <= NULL as true, CHAR ordering never holds for NULL. A NULL CHAR constant ordered
    // against NULL or CHAR keeps the CHAR semantics that a CHAR column gets.
    private static boolean isMultiCharText(Function arg, int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.STRING -> arg.getStrLen(null) > 1;
            case ColumnType.VARCHAR -> !isOneCharText(arg.getVarcharA(null));
            default -> false;
        };
    }

    private static boolean isNullCharOrderedAgainstNullOrChar(Function arg, Function other) {
        if (ColumnType.tagOf(arg.getType()) != ColumnType.CHAR || arg.getChar(null) != Numbers.CHAR_NULL) {
            return false;
        }
        final int otherType = other.getType();
        return otherType == ColumnType.NULL || otherType == ColumnType.CHAR;
    }

    private static SqlException invalidArgument(
            CharSequence name,
            int position,
            @Nullable ObjList<Function> args,
            @Transient IntList argPositions,
            FunctionFactoryDescriptor descriptor
    ) {
        SqlException ex = SqlException.position(position);
        if (descriptor != null) {
            if (args != null) {
                if (args.size() != descriptor.getSigArgCount()) {
                    ex.put("wrong number of arguments for function `").put(name)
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
                        final boolean isExpectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final boolean isActualConstant = args.getQuick(i).isConstant();

                        if (FunctionFactoryDescriptor.isArray(typeWithFlags)) {
                            // we expect arg to be a compatible array
                            if (ColumnType.isArray(actualType)
                                    && expectedType == ColumnType.decodeArrayElementType(actualType)
                                    && (!isExpectedConstant || isActualConstant)) {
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
                            if (expectedType != actualType || (isExpectedConstant && !isActualConstant)) {
                                handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                                break;
                            }
                        }
                    }
                } else {
                    ex.put("argument type mismatch for function `").put(name).put('`');
                    for (int i = 0, n = descriptor.getSigArgCount(); i < n; i++) {
                        final int typeWithFlags = descriptor.getArgTypeWithFlags(i);
                        final int expectedType = FunctionFactoryDescriptor.toTypeTag(typeWithFlags);
                        final boolean isExpectedConstant = FunctionFactoryDescriptor.isConstant(typeWithFlags);
                        final int actualType = args.getQuick(i).getType();
                        final boolean isActualConstant = args.getQuick(i).isConstant();

                        if (expectedType != actualType || (isExpectedConstant && !isActualConstant)) {
                            ex.put(" at #").put(i + 1);
                            handleExpectedAndActual(argPositions, ex, i, expectedType, actualType);
                        }
                    }
                }
                Misc.freeObjList(args, ex);
                return ex;
            }

            ex.put("function `");
            ex.put(name);
            ex.put("` requires arguments: ");
            ex.put(name);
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

        OperatorExpression op = OperatorExpression.getRegistry().getOperatorDefinition(name);
        if (op == null) {
            // function, not an operator, is not found
            if (args != null) {
                ex.put("there is no matching function `").put(name).put("` with the argument types: (");
                for (int i = 0, n = args.size(); i < n; i++) {
                    if (i > 0) {
                        ex.put(", ");
                    }
                    putArgType(args, i, ex);
                }
                ex.put(')');
            } else {
                ex.put("function `").put(name).put("` requires arguments");
            }
            Misc.freeObjList(args, ex);
            return ex;
        }

        if (args != null && args.size() == 2) {
            // binary operator not found
            // function, not an operator, is not found
            ex.put("there is no matching operator `").put(name).put("` with the argument types: ");
            putArgType(args, 0, ex);
            ex.put(' ');
            ex.put(name);
            ex.put(' ');
            putArgType(args, 1, ex);
            Misc.freeObjList(args, ex);
            return ex;
        }

        assert args != null;

        // Unary operator with the specific argument types not found.
        // function, not an operator, is not found
        ex.put("there is no matching operator `").put(name).put("` with the argument type: ");
        putArgType(args, 0, ex);
        Misc.freeObjList(args, ex);
        return ex;
    }

    private static SqlException invalidFunction(CharSequence name, int position, ObjList<Function> args) {
        if (isUnnestKeyword(name)) {
            final SqlException ex = SqlException.position(position)
                    .put("UNNEST cannot be used as an expression; use it in the FROM clause");
            Misc.freeObjList(args, ex);
            return ex;
        }
        SqlException ex = SqlException.position(position);
        ex.put("unknown function name");
        ex.put(": ");
        ex.put(name);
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

    /**
     * The DATE constant text that a DATE parameter no comparison reads receives converts to: a timestamp literal at
     * millisecond precision, its fraction truncated.
     */
    private static long parseDate(CharSequence str, int position) throws SqlException {
        try {
            return MillisTimestampDriver.INSTANCE.parseFloorLiteral(str);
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

    // Checks a call or SHOW statement before it is constructed, a rejected one must not run at all. A PIVOT IN subquery
    // that derives an ordinary view's metadata rejects administrative ones, and a compile that stores the result in a
    // materialized or live view, at CREATE or at refresh, rejects administrative and catalogue ones alike.
    private void admitRequirements(int requirements, int position, CharSequence name, boolean isStatement, SqlExecutionContext executionContext)
            throws SqlException {
        if (requirements == SqlExecutionRequirements.NONE) {
            return;
        }
        if ((requirements & SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
            final int requirementPosition = getRequirementPosition(position);
            if (executionContext.isViewMetadataSubquery()) {
                SqlExecutionRequirements.checkViewMetadataSubquery(RequirementFact.administrative(name, requirementPosition, isStatement));
            }
            if (isCapturing(CAPTURED_ADMINISTRATIVE)) {
                capture(CAPTURED_ADMINISTRATIVE, RequirementFact.administrative(name, requirementPosition, isStatement));
            }
        }
        if (executionContext.allowNonDeterministicFunctions()) {
            return;
        }
        if (executionContext.isMatViewCompile()) {
            executionRequirements.defer(requirements, getRequirementPosition(position), name, isStatement, executionContext.getTableFunctionView());
        } else {
            SqlExecutionRequirements.checkStoredView(requirements, getRequirementPosition(position), name, isStatement,
                    executionContext.getTableFunctionView(), executionContext);
        }
    }

    // Records the fact in the slot at the offset of every open capture that has none yet, innermost first. Every
    // capture that encloses one holding a fact holds one too, so the walk stops at the first capture that holds one.
    private void capture(int offset, RequirementFact fact) {
        for (int i = capturedFacts.size() - 2 + offset; i > -1 && capturedFacts.getQuick(i) == null; i -= 2) {
            capturedFacts.setQuick(i, fact);
        }
    }

    private FunctionFactoryDescriptor castConversion(Class<? extends FunctionFactory> factoryClass) {
        final FunctionFactoryDescriptor cast = functionFactoryCache.getCastOverload(factoryClass);
        if (cast == null) {
            throw new IllegalStateException("implicit conversion factory is not registered as a cast");
        }
        return cast;
    }

    /**
     * Reports whether {@link #createImplicitCast} wraps a non-constant function of {@code fromType} in a cast to
     * {@code toType}. Keep aligned with {@link #createImplicitCastOrNull}.
     */
    public static boolean hasImplicitCast(int fromType, int toType) {
        switch (fromType) {
            case ColumnType.STRING, ColumnType.SYMBOL -> {
                if (toType == ColumnType.UUID
                        || ColumnType.isTimestamp(toType)
                        || ColumnType.isArray(toType) && ColumnType.decodeArrayElementType(toType) == ColumnType.DOUBLE
                        || ColumnType.isGeoHash(toType)
                        || ColumnType.isDecimal(toType)) {
                    return true;
                }
            }
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> {
                if (toType == ColumnType.UUID
                        || ColumnType.isTimestamp(toType)
                        || ColumnType.isGeoHash(toType)
                        || ColumnType.isDecimal(toType)) {
                    return true;
                }
            }
            case ColumnType.UUID, ColumnType.IPv4 -> {
                if (toType == ColumnType.STRING || toType == ColumnType.VARCHAR) {
                    return true;
                }
            }
            case ColumnType.CHAR -> {
                if (toType == ColumnType.SYMBOL || ColumnType.isDecimal(toType)) {
                    return true;
                }
            }
            default -> {
                if (ColumnType.isGeoHash(fromType) && ColumnType.isGeoHash(toType)
                        && ColumnType.getGeoHashBits(toType) < ColumnType.getGeoHashBits(fromType)) {
                    return true;
                }
            }
        }
        if (ColumnType.isDecimal(toType)) {
            return switch (ColumnType.tagOf(fromType)) {
                case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                     ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256,
                     ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
                default -> false;
            };
        }
        return false;
    }

    @Nullable
    private Function createImplicitCastOrNull(
            int position,
            Function function,
            int toType,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        int fromType = function.getType();
        switch (fromType) {
            case ColumnType.STRING, ColumnType.SYMBOL -> {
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
                    return CastStrToDecimalFunctionFactory.newInstance(
                            sqlExecutionContext.getDecimal256(), position, toType, function
                    );
                }
            }
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> {
                if (toType == ColumnType.UUID) {
                    return new CastVarcharToUuidFunctionFactory.Func(function);
                } else if (ColumnType.isTimestamp(toType)) {
                    return new CastVarcharToTimestampFunctionFactory.Func(function, toType);
                } else if (ColumnType.isGeoHash(toType)) {
                    return CastVarcharToGeoHashFunctionFactory.newInstance(position, toType, function);
                } else if (ColumnType.isDecimal(toType)) {
                    return CastVarcharToDecimalFunctionFactory.newInstance(
                            sqlExecutionContext.getDecimal256(), position, toType, function
                    );
                }
            }
            case ColumnType.UUID -> {
                if (toType == ColumnType.STRING) {
                    return new CastUuidToStrFunctionFactory.Func(function);
                } else if (toType == ColumnType.VARCHAR) {
                    return new CastUuidToVarcharFunctionFactory.Func(function);
                }
            }
            case ColumnType.CHAR -> {
                if (toType == ColumnType.SYMBOL) {
                    return new CastCharToSymbolFunctionFactory.Func(function, position);
                } else if (ColumnType.isDecimal(toType)) {
                    return CastStrToDecimalFunctionFactory.newInstance(
                            sqlExecutionContext.getDecimal256(), position, toType, function
                    );
                }
            }
            case ColumnType.IPv4 -> {
                if (toType == ColumnType.STRING) {
                    return new CastIPv4ToStrFunctionFactory.Func(function);
                }
                if (toType == ColumnType.VARCHAR) {
                    return new CastIPv4ToVarcharFunctionFactory.Func(function);
                }
            }
            default -> {
                if (ColumnType.isGeoHash(fromType)) {
                    int fromGeoBits = ColumnType.getGeoHashBits(fromType);
                    int toGeoBits = ColumnType.getGeoHashBits(toType);
                    if (ColumnType.isGeoHash(toType) && toGeoBits < fromGeoBits) {
                        return CastGeoHashToGeoHashFunctionFactory.newInstance(position, function, toType, fromType);
                    }
                }
            }
        }
        if (ColumnType.isDecimal(toType)) {
            return DecimalUtil.getImplicitCastFunction(function, position, toType, sqlExecutionContext);
        }
        return null;
    }

    private Function createNamedParameter(int position, CharSequence name, SqlExecutionContext executionContext) throws SqlException {
        Function function = getBindVariableService(executionContext).getFunction(name);
        if (function == null) {
            throw SqlException.position(position).put("undefined bind variable: ").put(name);
        }
        return new NamedParameterLinkFunction(Chars.toString(name), function.getType());
    }

    private int declaredResultType(FunctionFactory factory, ObjList<Function> args) {
        argTypes.clear();
        for (int i = 0, n = args == null ? 0 : args.size(); i < n; i++) {
            argTypes.add(args.getQuick(i).getType());
        }
        return factory.getResultType(argTypes);
    }

    /**
     * The factory a switch builds the = of its WHEN constants with: a resolver of its own, so the nested resolution
     * leaves the state of the call this resolver constructs untouched.
     */
    private SwitchFunctionFactory.EqualityFactory equalityFactory() {
        if (equalityResolver == null) {
            equalityResolver = new FunctionResolver(configuration, functionFactoryCache);
        }
        return equalityResolver;
    }

    private Function functionToConstant(Function function, int position, boolean materializeArrayViews) {
        Function newFunction;
        try {
            newFunction = functionToConstant0(function, materializeArrayViews);
        } catch (ImplicitCastException e) {
            Misc.free(function, e);
            throw e.getPosition() == 0 ? e.position(position) : e;
        } catch (Throwable th) {
            Misc.free(function, th);
            throw th;
        }

        // Sometimes functionToConstant0 returns same instance as passed in parameter
        if (newFunction != function) {
            // and we want to close underlying function only in case it's different form returned newFunction
            try {
                function.close();
            } catch (Throwable th) {
                Misc.free(newFunction, th);
                throw th;
            }
        }
        return newFunction;
    }

    private Function functionToConstant0(Function function, boolean materializeArrayViews) {
        int type = function.getType();
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.INT -> {
                if (function instanceof IntConstant) {
                    yield function;
                }
                final int intConst = function.getInt(null);
                yield intConst == Numbers.INT_NULL ? IntConstant.NULL : IntConstant.newInstance(intConst);
            }
            case ColumnType.BOOLEAN -> function instanceof BooleanConstant
                    ? function
                    : BooleanConstant.of(function.getBool(null));
            case ColumnType.BYTE -> function instanceof ByteConstant
                    ? function
                    : ByteConstant.newInstance(function.getByte(null));
            case ColumnType.SHORT -> function instanceof ShortConstant
                    ? function
                    : ShortConstant.newInstance(function.getShort(null));
            case ColumnType.CHAR -> function instanceof CharConstant
                    ? function
                    : CharConstant.newInstance(function.getChar(null));
            case ColumnType.FLOAT -> function instanceof FloatConstant
                    ? function
                    : FloatConstant.newInstance(function.getFloat(null));
            case ColumnType.DOUBLE -> function instanceof DoubleConstant
                    ? function
                    : DoubleConstant.newInstance(function.getDouble(null));
            case ColumnType.LONG -> function instanceof LongConstant
                    ? function
                    : LongConstant.newInstance(function.getLong(null));
            case ColumnType.LONG256 -> function instanceof Long256Constant
                    ? function
                    : new Long256Constant(function.getLong256A(null));
            case ColumnType.LONG128 -> new Long128Constant(function.getLong128Lo(null), function.getLong128Hi(null));
            case ColumnType.GEOBYTE -> function instanceof GeoByteConstant
                    ? function
                    : new GeoByteConstant(function.getGeoByte(null), type);
            case ColumnType.GEOSHORT -> function instanceof GeoShortConstant
                    ? function
                    : new GeoShortConstant(function.getGeoShort(null), type);
            case ColumnType.GEOINT -> function instanceof GeoIntConstant
                    ? function
                    : new GeoIntConstant(function.getGeoInt(null), type);
            case ColumnType.GEOLONG -> function instanceof GeoLongConstant
                    ? function
                    : new GeoLongConstant(function.getGeoLong(null), type);
            case ColumnType.DATE -> function instanceof DateConstant
                    ? function
                    : DateConstant.newInstance(function.getDate(null));
            case ColumnType.STRING -> function instanceof StrConstant
                    ? function
                    : StrConstant.fromValue(function.getStrA(null));
            case ColumnType.VARCHAR -> function instanceof VarcharConstant
                    ? function
                    : VarcharConstant.fromValue(function.getVarcharA(null));
            case ColumnType.SYMBOL -> function instanceof SymbolConstant
                    ? function
                    : SymbolConstant.fromValue(function.getSymbol(null));
            case ColumnType.TIMESTAMP -> function instanceof TimestampConstant
                    ? function
                    : TimestampConstant.newInstance(function.getTimestamp(null), type);
            case ColumnType.UUID -> function instanceof UuidConstant
                    ? function
                    : new UuidConstant(function.getLong128Lo(null), function.getLong128Hi(null));
            case ColumnType.IPv4 -> function instanceof IPv4Constant
                    ? function
                    : IPv4Constant.newInstance(function.getIPv4(null));
            case ColumnType.ARRAY -> {
                if (function instanceof ArrayConstant) {
                    yield function;
                }
                final ArrayView array = function.getArray(null);
                if (array instanceof FunctionArray || materializeArrayViews && array != null
                        && ColumnType.isSupportedArrayElementType(ColumnType.decodeArrayElementType(type))) {
                    yield array.isNull() ? new NullArrayConstant(type) : new ArrayConstant(array);
                }
                yield function;
            }
            case ColumnType.DECIMAL8 -> function instanceof Decimal8Constant
                    ? function
                    : new Decimal8Constant(function.getDecimal8(null), type);
            case ColumnType.DECIMAL16 -> function instanceof Decimal16Constant
                    ? function
                    : new Decimal16Constant(function.getDecimal16(null), type);
            case ColumnType.DECIMAL32 -> function instanceof Decimal32Constant
                    ? function
                    : new Decimal32Constant(function.getDecimal32(null), type);
            case ColumnType.DECIMAL64 -> function instanceof Decimal64Constant
                    ? function
                    : new Decimal64Constant(function.getDecimal64(null), type);
            case ColumnType.DECIMAL128 -> {
                if (function instanceof Decimal128Constant) {
                    yield function;
                }
                Decimal128 d = Misc.getThreadLocalDecimal128();
                function.getDecimal128(null, d);
                yield new Decimal128Constant(d.getHigh(), d.getLow(), type);
            }
            case ColumnType.DECIMAL256 -> {
                if (function instanceof Decimal256Constant) {
                    yield function;
                }
                Decimal256 d = Misc.getThreadLocalDecimal256();
                function.getDecimal256(null, d);
                yield new Decimal256Constant(d.getHh(), d.getHl(), d.getLh(), d.getLl(), type);
            }
            default -> function;
        };
    }

    // Whether the innermost open capture has no fact at the offset yet; the captures enclosing it then may lack one too.
    private boolean isCapturing(int offset) {
        final int size = capturedFacts.size();
        return size > 0 && capturedFacts.getQuick(size - 2 + offset) == null;
    }

    /**
     * What {@link #resolveCastOrOverload} resolved one call to, and the conversions {@link #coerceArguments},
     * {@link #convertTemporalTextBound} and {@link #convertPolicyTextBound} then put in place of its arguments. A caller reuses
     * one instance for the calls it resolves one after another.
     */
    public static final class Resolution implements Mutable {
        private final IntList conversionTypes = new IntList();
        private final ObjList<FunctionFactoryDescriptor> conversions = new ObjList<>();
        private BoundExpression boundCast;
        private Function cast;
        private FunctionFactoryDescriptor overload;

        @Override
        public void clear() {
            conversionTypes.clear();
            conversions.clear();
            boundCast = null;
            cast = null;
            overload = null;
        }

        /**
         * The bound expression of the CAST that needs no factory the call resolved to, or null when it resolved to
         * {@link #getOverload()}.
         */
        public @Nullable BoundExpression getBoundCast() {
            return boundCast;
        }

        /**
         * The function of the CAST that needs no factory the call resolved to, or null when it resolved to
         * {@link #getOverload()}. The caller owns the function.
         */
        public @Nullable Function getCast() {
            return cast;
        }

        /**
         * The conversion whose function the last coercion or conversion of temporal or policy text put at the
         * argument index: a registered cast, a {@link TemporalTextFunctionFactory} or a
         * {@link PolicyTextFunctionFactory} descriptor, or null.
         */
        public @Nullable FunctionFactoryDescriptor getConversion(int index) {
            return conversions.getQuiet(index);
        }

        /**
         * The target column type for the conversion at {@code index}, or {@link ColumnType#UNDEFINED}.
         */
        public int getConversionType(int index) {
            return index < conversionTypes.size() ? conversionTypes.getQuick(index) : ColumnType.UNDEFINED;
        }

        /**
         * The overload the call resolved to, or null when it resolved to {@link #getCast()}.
         */
        public FunctionFactoryDescriptor getOverload() {
            return overload;
        }
    }

    /**
     * The arguments of a call whose temporal text
     * {@link #convertTemporalText(FunctionFactoryDescriptor, TemporalTextArguments, boolean)} converts: the functions of
     * a call the resolver constructs, or the bound expressions of a call a rewrite describes.
     */
    public interface TemporalTextArguments<E extends Exception> {
        /**
         * Replaces argument {@code index} by its conversion to {@code type}.
         *
         * @throws E the error of the conversion, which the functions of a call raise for constant text that spells no
         *           value, see {@link TemporalTextFunctionFactory}
         */
        void convertArgument(int index, FunctionFactoryDescriptor conversion, int type) throws E;

        int getArgumentCount();

        /**
         * The flags of argument {@code index}, see {@link FunctionFlags#of}.
         */
        int getArgumentFlags(int index);

        int getArgumentType(int index);
    }

    /**
     * The error {@link #coerceArguments} reports for the constant text argument at {@code index} of the named call
     * that does not convert to its TIMESTAMP parameter.
     */
    @FunctionalInterface
    public interface TimestampTextError {
        TimestampTextError INVALID_DATE = (name, index, text, position) -> SqlException.invalidDate(text, position);

        SqlException timestampTextError(CharSequence name, int index, CharSequence text, int position);
    }

    // The functions of a call the resolver converts the temporal text of, which it borrows for one conversion.
    private static final class FunctionArguments implements TemporalTextArguments<SqlException>, Mutable {
        private ObjList<Function> args;
        private ObjList<FunctionFactoryDescriptor> conversions;
        private IntList positions;

        @Override
        public void clear() {
            args = null;
            conversions = null;
            positions = null;
        }

        @Override
        public void convertArgument(int index, FunctionFactoryDescriptor conversion, int type) throws SqlException {
            args.setQuick(index, TemporalTextFunctionFactory.convert(conversion, args.getQuick(index), type, positions.getQuick(index)));
            conversions.setQuick(index, conversion);
        }

        @Override
        public int getArgumentCount() {
            return args.size();
        }

        @Override
        public int getArgumentFlags(int index) {
            return FunctionFlags.of(args.getQuick(index));
        }

        @Override
        public int getArgumentType(int index) {
            return args.getQuick(index).getType();
        }

        private FunctionArguments of(ObjList<Function> args, IntList positions, ObjList<FunctionFactoryDescriptor> conversions) {
            this.args = args;
            this.positions = positions;
            this.conversions = conversions;
            return this;
        }
    }
}
