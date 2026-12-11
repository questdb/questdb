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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlParser;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.SubsampleValidator;
import io.questdb.griffin.engine.functions.cast.CastStrToGeoHashFunctionFactory;
import io.questdb.griffin.engine.functions.cast.CastVarcharToGeoHashFunctionFactory;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowExpression;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Long256Impl;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Uuid;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import io.questdb.std.datetime.millitime.Dates;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;

import static io.questdb.griffin.bind.BindContext.*;

final class SampleByBinder {
    private static final String FROM_BOUND_ERROR = "from lower bound must be a constant expression convertible to a TIMESTAMP";
    private static final String OFFSET_ERROR = "offset must be a constant expression of STRING or CHAR type";
    private static final String TIMEZONE_ERROR = "timezone must be a constant expression of STRING or CHAR type";
    private static final String TO_BOUND_ERROR = "to upper bound must be a constant expression convertible to a TIMESTAMP";
    private final SqlBinder binder;
    private final CairoConfiguration configuration;
    private final BindContext ctx;
    private final Long256Impl fillLong256 = new Long256Impl();
    private final StringSink fillSink = new StringSink();
    private final Uuid fillUuid = new Uuid();
    private final WindowBinder windowBinder;

    SampleByBinder(
            BindContext ctx,
            SqlBinder binder,
            CairoConfiguration configuration,
            WindowBinder windowBinder
    ) {
        this.ctx = ctx;
        this.binder = binder;
        this.configuration = configuration;
        this.windowBinder = windowBinder;
    }

    /**
     * The column the buckets floor: the input's designated timestamp or, over a join whose step NULL-extends its first
     * input and so designates none, the first input's. Bucketing requires no row order, and the NULL-extended rows form
     * a NULL bucket.
     */
    private static int bucketTimestampColumnId(LogicalPlan input) {
        final int timestampId = input.getOutput().getTimestampColumnId();
        return timestampId < 0 && input instanceof JoinPlan join
                ? join.getInputs().getQuick(0).getSourceOutput().getTimestampColumnId()
                : timestampId;
    }

    private static int groupingSetsSourcePosition(QueryModel source) {
        if (source.getTableNameExpr() != null) {
            return source.getTableNameExpr().position;
        }
        return source.getNestedModel() != null ? source.getNestedModel().getModelPosition() : source.getModelPosition();
    }

    private static boolean isPlainTableRead(QueryModel source, LogicalPlan input) {
        return source.getTableNameExpr() != null
                && LogicalPlans.expiringScan(input instanceof JoinPlan join ? join.getInputs().getQuick(0).getInput() : input) == null;
    }

    private static boolean hasLinearFill(QueryModel source) {
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        for (int i = 0, n = fill.size(); i < n; i++) {
            if (SqlKeywords.isLinearKeyword(fill.getQuick(i).token)) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when a time zone that only execution knows converts the FROM origin of a stride shorter than a day to UTC,
     * which the bucket cannot floor from, as it takes a constant origin. Only a period literal reaches here: an
     * expression stride requires the cursor, see {@link #requiresSampleByCursorAlignment}.
     */
    private static boolean hasRuntimeZonedOrigin(QueryModel source, GroupingPlan sampleBy) {
        assert source.getSampleByUnit() == null : "an expression stride requires the SAMPLE BY cursor";
        return source.getSampleByFrom() != null && isSubDayPeriod(source.getSampleBy()) && sampleBy.getTimezone() != null
                && !(sampleBy.getTimezone() instanceof ConstantExpression);
    }

    /**
     * True when the SAMPLE BY unit buckets the timestamps by a fixed width, as every unit up to a day does.
     */
    private static boolean isFixedWidthUnit(char unit) {
        return switch (unit) {
            case 'n', 'U', 'T', 's', 'm', 'h', 'd' -> true;
            default -> false;
        };
    }

    /**
     * True when the FILL value is a minus sign over a numeric literal, which the fill names as one signed literal and
     * broadcasts as a constant. Its value binds as the expression, as INSERT binds it: {@code -2_147_483_648} is the
     * LONG the minus sign over {@code 2_147_483_648} gives.
     */
    private static boolean isSignedFillLiteral(ExpressionNode expression) {
        final ExpressionNode operand = expression.rhs;
        return expression.type == ExpressionNode.OPERATION && expression.paramCount == 1 && Chars.equals(expression.token, '-')
                && operand != null && operand.type == ExpressionNode.CONSTANT && !operand.token.isEmpty()
                && (Character.isDigit(operand.token.charAt(0)) || operand.token.charAt(0) == '.');
    }

    /**
     * True when the unit that ends the SAMPLE BY period literal {@code period} is shorter than a day. The parser takes
     * the literal from a lexer token, which is never empty.
     */
    private static boolean isSubDayPeriod(ExpressionNode period) {
        return CommonUtils.isSubDayUnit(period.token.charAt(TimestampSamplerFactory.periodUnitIndex(period.token)));
    }

    /**
     * True when the SAMPLE BY aligns its buckets to the UTC calendar at no offset: no time zone or a constant UTC one,
     * and a constant offset of zero.
     */
    private static boolean isUtcCalendar(GroupingPlan plan) {
        if (!(plan.getOffset() instanceof ConstantExpression offset) || offset.getStrValue() == null) {
            return false;
        }
        final long parsed = Dates.parseOffset(offset.getStrValue());
        if (parsed == Numbers.LONG_NULL || Numbers.decodeLowInt(parsed) != 0) {
            return false;
        }
        final BoundExpression timezone = plan.getTimezone();
        return timezone == null || timezone instanceof ConstantExpression zone
                && (zone.getStrValue() == null || Chars.equalsIgnoreCase(zone.getStrValue(), "UTC"));
    }

    private static boolean hasSubsampleSourceTimestamp(LogicalPlan plan) {
        for (; plan != null; plan = plan.inputCount() > 0 ? plan.inputAt(0) : null) {
            if (plan.getOutput().getTimestampIndex() >= 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the SAMPLE BY of {@code source} takes a shape only the cursor computes, see
     * {@link GroupingPlan#isSampleByCursorRequired()}, apart from a FROM that a runtime time zone converts. A FROM
     * other than a constant literal, such as a bare name that reads as a zero-argument call, binds to a value only
     * execution knows, while the bucket floors from a constant origin.
     */
    private static boolean requiresSampleByCursorAlignment(QueryModel source) {
        final ExpressionNode from = source.getSampleByFrom();
        if (source.getSampleByOffset() == null || source.getSampleByUnit() != null || from != null && from.type != ExpressionNode.CONSTANT) {
            return true;
        }
        return hasLinearFill(source);
    }

    /**
     * Records the SAMPLE BY period literal {@code period}, such as {@code 15m}, on {@code grouping}: its stride, which
     * {@link TimestampSamplerFactory#parsePeriodStride} validates, and the unit letter that ends it.
     */
    private static void setPeriodLiteral(GroupingPlan grouping, ExpressionNode period) throws SqlException {
        final int unitIndex = TimestampSamplerFactory.periodUnitIndex(period.token);
        grouping.setPeriod(period.token, TimestampSamplerFactory.parsePeriodStride(period.token, period.position), period.position,
                period.token.charAt(unitIndex), period.position + unitIndex);
    }

    /**
     * Records on {@code sampleBy} the facts of the SAMPLE BY of {@code source} and of its input from which the
     * optimiser picks the operator, see {@link GroupingPlan#isSampleByCursorRequired()}.
     */
    private static void setSampleByFacts(
            QueryModel source, LogicalPlan sourcePlan, GroupingPlan sampleBy, boolean isCursorRequired, int timestampType
    ) {
        sampleBy.setSampleByCursorRequired(isCursorRequired);
        sampleBy.setSampleByDesignatedInput(sourcePlan.getOutput().getTimestampColumnId() >= 0);
        sampleBy.setSampleByFill(hasFill(source));
        sampleBy.setSampleByRange(source.getSampleByFrom() != null || source.getSampleByTo() != null);
        sampleBy.setSampleBySteppableStride(TimestampSamplerFactory.isSteppableStride(timestampType, sampleBy.getStride(), sampleBy.getPeriodUnit()));
        sampleBy.setSampleByTableInput(isPlainTableRead(source, sourcePlan));
        sampleBy.setSampleByTimestampDeclaration(source.getTimestamp() != null);
    }

    private static SqlException fillTypeMismatch(int position, int fillType, int targetType) {
        return SqlException.$(position, "fill value of type ").put(ColumnType.nameOf(fillType))
                .put(" cannot fill column of type ").put(ColumnType.nameOf(targetType));
    }

    /**
     * Fails with {@code message} at the expression when its type, once known, does not convert to {@code type}.
     */
    private static void validateConvertible(BoundExpression expression, int type, CharSequence message) throws SqlException {
        if (expression != null && expression.getDataType() != ColumnType.UNDEFINED && !ColumnType.isConvertibleFrom(expression.getDataType(), type)) {
            throw SqlException.$(expression.getPosition(), message);
        }
    }

    private static void validateFillNull(int type, int position) throws SqlException {
        final int tag = ColumnType.tagOf(type);
        if (tag == ColumnType.BOOLEAN || tag == ColumnType.CHAR) {
            throw SqlException.$(position, "fill value of type NULL cannot fill column of type ")
                    .put(ColumnType.nameOf(type));
        }
    }

    private static void validateFillPrev(ExpressionNode expression) throws SqlException {
        if (expression.type != ExpressionNode.LITERAL
                && !(expression.type == ExpressionNode.FUNCTION && expression.paramCount == 1
                && expression.rhs != null && expression.rhs.type == ExpressionNode.LITERAL)) {
            throw SqlException.$(expression.position, "PREV argument must be a single column name");
        }
    }

    private static void validateFillPrevType(int targetType, int sourceType, CharSequence sourceName, int position) throws SqlException {
        final int targetTag = ColumnType.tagOf(targetType);
        final int sourceTag = ColumnType.tagOf(sourceType);
        if (targetTag == ColumnType.SYMBOL || sourceTag == ColumnType.SYMBOL) {
            throw SqlException.$(position, "FILL(PREV(").put(sourceName)
                    .put(")) is not supported on SYMBOL columns; use bare FILL(PREV) instead");
        }
        final boolean isExactTypeRequired = ColumnType.isDecimal(targetType) || ColumnType.isGeoHash(targetType)
                || targetTag == ColumnType.ARRAY || targetTag == ColumnType.TIMESTAMP || targetTag == ColumnType.INTERVAL;
        if (isExactTypeRequired ? targetType != sourceType : targetTag != sourceTag) {
            throw SqlException.$(position, "FILL(PREV(").put(sourceName).put(")): source type ")
                    .put(ColumnType.nameOf(sourceType)).put(" cannot fill target column of type ")
                    .put(ColumnType.nameOf(targetType));
        }
    }

    private static void validateRuntimeConstant(BoundExpression expression, int type, CharSequence message) throws SqlException {
        if (expression != null && expression.getDataType() != ColumnType.UNDEFINED
                && (expression.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == 0) {
            throw SqlException.$(expression.getPosition(), message);
        }
        validateConvertible(expression, type, message);
    }

    /**
     * The FILL value as a constant the fill reads for a column of {@code targetType}: a timestamp parses from the
     * quoted token, and any other constant converts as INSERT converts it into a column of that type, failing at the
     * value where INSERT fails. A value the fill reads as it is, a numeric widening, keeps its type; any other pair
     * converts through its implicit cast function, such as INT to DECIMAL, or else folds through
     * {@link GroupByUtils#foldFillConstant}. STRING, VARCHAR and SYMBOL columns read any text value as it is. An array
     * value, which no constant holds, binds as the cast to the column's type that its implicit cast function performs,
     * so the generator only instantiates it.
     */
    private BoundExpression bindFillConstant(
            BoundExpression value,
            int targetType,
            CharSequence fillToken,
            int fillPosition,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (ColumnType.isTimestamp(targetType)) {
            // The target's driver parses the quoted token, so the value takes the target's precision.
            if (!Chars.isQuoted(fillToken)) {
                throw SqlException.position(fillPosition).put("Invalid fill value: '").put(fillToken)
                        .put("'. Timestamp fill value must be in quotes. Example: '2019-01-01T00:00:00.000Z'");
            }
            try {
                return ctx.planNodes.constants.next().ofTimestamp(
                        ColumnType.getTimestampDriver(targetType).parseQuotedLiteral(fillToken), targetType, value.getPosition());
            } catch (NumericException e) {
                throw GroupByUtils.invalidSampleByFillValue(fillToken, fillPosition);
            }
        }
        // A value read once, at compile time, must be a constant: a bind variable fails here whatever its type.
        if ((value.getFunctionFlags() & BoundExpression.NON_DETERMINISTIC) != 0 || (value.getFunctionFlags() & BoundExpression.CONSTANT) == 0) {
            throw SqlException.$(fillPosition, "fill value must be a constant expression");
        }
        final int fillType = value.getDataType();
        if (!ColumnType.isConvertibleFrom(fillType, targetType)) {
            throw fillTypeMismatch(fillPosition, fillType, targetType);
        }
        if (!GroupByUtils.isFillConversionRequired(fillType, targetType)) {
            return value;
        }
        if (ColumnType.isArray(targetType)) {
            if (fillType != ColumnType.STRING && fillType != ColumnType.SYMBOL) {
                throw fillTypeMismatch(fillPosition, fillType, targetType);
            }
            return ctx.functionBinder.bindCall("cast", value.getPosition(), value,
                    ctx.planNodes.types.next().of(targetType, value.getPosition()), ctx.emptySchema, executionContext);
        }
        assert value instanceof ConstantExpression : "expected folded constant fill expression: " + value;
        return foldFillConstant((ConstantExpression) value, fillType, targetType, fillPosition, executionContext);
    }

    private BoundExpression bindFillValue(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        if (expression.type == ExpressionNode.LITERAL || ctx.isAggregate(expression)) {
            throw GroupByUtils.invalidSampleByFillValue(expression.token, expression.position);
        }
        return ctx.functionBinder.bind(expression, ctx.emptySchema, null, executionContext);
    }

    private BoundExpression bindSampleByBound(ExpressionNode bound, int timestampType, CharSequence error, SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression expression = bindSampleByParameter(bound, timestampType, executionContext);
        validateRuntimeConstant(expression, timestampType, error);
        return expression;
    }

    /**
     * The OFFSET a SAMPLE BY cursor or fill reads, which must be a constant or runtime-constant expression of a type
     * convertible to STRING: the node {@link #sampleByOffset} returns, and, for an offset other than a literal,
     * {@code coalesce(offset, '00:00')}, which reads a NULL offset as the default when the cursor opens, so that a NULL
     * offset aligns the buckets as an omitted one does.
     */
    private BoundExpression bindSampleByOffset(ExpressionNode offset, SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression raw = bindSampleByParameter(offset, ColumnType.STRING, executionContext);
        validateRuntimeConstant(raw, ColumnType.STRING, OFFSET_ERROR);
        if (offset == null || offset.type == ExpressionNode.CONSTANT) {
            return raw;
        }
        final BoundExpression zeroOffset = ctx.planNodes.constants.next().ofString("00:00", offset.position);
        final BoundExpression bound = ctx.functionBinder.bindCall(
                "coalesce", offset.position, raw, zeroOffset, ctx.emptySchema, executionContext
        );
        validateRuntimeConstant(bound, ColumnType.STRING, OFFSET_ERROR);
        return bound;
    }

    private BoundExpression bindSampleByParameter(ExpressionNode expression, int type, SqlExecutionContext executionContext) throws SqlException {
        if (expression == null) {
            return null;
        }
        if (ctx.isAggregate(expression)) {
            throw SqlException.$(expression.position, "Aggregate function cannot be passed as an argument");
        }
        return ctx.functionBinder.bind(expression, ctx.emptySchema, null, type, executionContext);
    }

    /**
     * The bound {@code value}, a time in the bound time zone {@code timezone}, as the UTC timestamp of
     * {@code timestampType} it names.
     */
    private BoundExpression bindSampleByUtc(
            BoundExpression value, BoundExpression timezone, int timestampType, SqlExecutionContext executionContext
    ) throws SqlException {
        final int position = value.getPosition();
        final BoundExpression utc = ctx.functionBinder.bindCall("to_utc", position, value, timezone, ctx.emptySchema, executionContext);
        return utc.getDataType() == timestampType ? utc
                : ctx.functionBinder.bindCall("cast", position, utc, ctx.planNodes.types.next().of(timestampType, position), ctx.emptySchema, executionContext);
    }

    /**
     * Binds the bound value as its own preparation, so the interval consumer adopts it, and compares the
     * timestamp against a placeholder for it.
     */
    private BoundExpression bindSampleByRangeComparison(LogicalPlan input, QueryModel source, CharSequence operator,
                                                        ExpressionNode bound, SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema output = input.getOutput();
        final BoundExpression value = ctx.functionBinder.bind(bound, output, sourceAlias(source), executionContext);
        final int placeholderId = ctx.planNodes.nextColumnId();
        ctx.tmpScope.copyFrom(output);
        ctx.tmpScope.add(placeholderId, "", value.getDataType(), false);
        try {
            final BoundExpression comparison = ctx.functionBinder.bindCall(operator, 0, sampleByTimestampColumn(output, 0),
                    ctx.planNodes.columns.next().of(placeholderId, value.getDataType(), bound.position), ctx.tmpScope, executionContext);
            return ctx.expressionRewriter.moveToColumn(comparison, placeholderId, value);
        } finally {
            ctx.tmpScope.clear();
        }
    }

    /**
     * The text of the FILL value: the signed literal of {@link #isSignedFillLiteral}, otherwise the token as written.
     */
    private CharSequence fillToken(ExpressionNode expression) {
        if (!isSignedFillLiteral(expression)) {
            return expression.token;
        }
        final CharacterStoreEntry entry = ctx.characterStore.newEntry();
        entry.put('-').put(expression.rhs.token);
        return entry.toImmutable();
    }

    /**
     * Scalar sub-query bounds bind as runtime-constant timestamps on every SAMPLE BY path: the bucket, the cursor,
     * the fill and the range filter.
     */
    private void markTimestampSubqueries(QueryModel source, int timestampType) {
        final BindScope.SampleByScope sampleBy = ctx.scope().sampleBy();
        sampleBy.timestampSubqueryType = timestampType;
        final ExpressionNode from = source.getSampleByFrom();
        sampleBy.timestampFromSubquery = from != null && from.type == ExpressionNode.QUERY ? from.queryModel : null;
        final ExpressionNode to = source.getSampleByTo();
        sampleBy.timestampToSubquery = to != null && to.type == ExpressionNode.QUERY ? to.queryModel : null;
    }

    private ConstantExpression foldFillConstant(
            ConstantExpression constant,
            int fillType,
            int targetType,
            int fillPosition,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int pos = constant.getPosition();
        final short fromTag = ColumnType.tagOf(fillType);
        final short toTag = ColumnType.tagOf(targetType);
        final boolean isText = fromTag == ColumnType.STRING || fromTag == ColumnType.VARCHAR || fromTag == ColumnType.CHAR;
        final boolean isFloat = fromTag == ColumnType.FLOAT;
        final boolean isDouble = fromTag == ColumnType.DOUBLE;
        final boolean isString = fromTag == ColumnType.STRING || fromTag == ColumnType.VARCHAR;
        try {
            if (ColumnType.isDecimal(targetType)) {
                final ConstantExpression folded = DecimalUtil.castConstant(
                        constant, targetType, fillPosition, executionContext.getDecimal256(), ctx.planNodes.constants.next(), pos
                );
                if (folded == null) {
                    throw fillTypeMismatch(fillPosition, fillType, targetType);
                }
                return folded;
            }
            return switch (toTag) {
                case ColumnType.UUID -> {
                    if (fromTag == ColumnType.VARCHAR) {
                        SqlUtil.implicitCastStrAsUuid(constant.getVarcharValue(), fillUuid);
                    } else {
                        assert fromTag == ColumnType.STRING : ColumnType.nameOf(fillType);
                        SqlUtil.implicitCastStrAsUuid(constant.getStrValue(), fillUuid);
                    }
                    yield ctx.planNodes.constants.next().ofUuid(fillUuid.getLo(), fillUuid.getHi(), pos);
                }
                case ColumnType.STRING, ColumnType.VARCHAR, ColumnType.SYMBOL -> {
                    if (fromTag == ColumnType.UUID && toTag != ColumnType.SYMBOL) {
                        if (constant.isNull()) {
                            yield toTag == ColumnType.STRING
                                    ? ctx.planNodes.constants.next().ofString(null, pos)
                                    : ctx.planNodes.constants.next().ofVarchar(null, pos);
                        }
                        fillUuid.of(constant.getLong128Lo(), constant.getLong128Hi());
                        fillSink.clear();
                        fillUuid.toSink(fillSink);
                        yield toTag == ColumnType.STRING
                                ? ctx.planNodes.constants.next().ofString(fillSink.toString(), pos)
                                : ctx.planNodes.constants.next().ofVarchar(new Utf8String(fillSink), pos);
                    }
                    if (fromTag == ColumnType.IPv4 && toTag != ColumnType.SYMBOL) {
                        if (constant.isNull()) {
                            yield toTag == ColumnType.STRING
                                    ? ctx.planNodes.constants.next().ofString(null, pos)
                                    : ctx.planNodes.constants.next().ofVarchar(null, pos);
                        }
                        fillSink.clear();
                        Numbers.intToIPv4Sink(fillSink, constant.getIntValue());
                        yield toTag == ColumnType.STRING
                                ? ctx.planNodes.constants.next().ofString(fillSink.toString(), pos)
                                : ctx.planNodes.constants.next().ofVarchar(new Utf8String(fillSink), pos);
                    }
                    if (fromTag == ColumnType.CHAR && toTag == ColumnType.SYMBOL) {
                        final CharSequence text = constant.getStr();
                        yield ctx.planNodes.constants.next().ofSymbol(text == null ? null : text.toString(), pos);
                    }
                    yield constant;
                }
                case ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG -> {
                    final int toBits = ColumnType.getGeoHashBits(targetType);
                    if (fromTag == ColumnType.STRING || fromTag == ColumnType.SYMBOL) {
                        yield ctx.planNodes.constants.next().ofGeoHash(
                                CastStrToGeoHashFunctionFactory.parseGeoHash(constant.getStr(), fillPosition, toBits),
                                targetType,
                                pos
                        );
                    }
                    if (fromTag == ColumnType.VARCHAR) {
                        yield ctx.planNodes.constants.next().ofGeoHash(
                                CastVarcharToGeoHashFunctionFactory.parseGeoHash(constant.getUtf8(), fillPosition, toBits),
                                targetType,
                                pos
                        );
                    }
                    if (fromTag == ColumnType.CHAR && toTag == ColumnType.GEOBYTE) {
                        yield ctx.planNodes.constants.next().ofGeoHash(
                                SqlUtil.implicitCastCharAsGeoHash(constant.getChar(), targetType),
                                targetType,
                                pos
                        );
                    }
                    if (ColumnType.isGeoHash(fillType)) {
                        final int fromBits = ColumnType.getGeoHashBits(fillType);
                        if (toBits < fromBits) {
                            yield constant.isNull()
                                    ? ctx.planNodes.constants.next().ofNullOfType(targetType, pos)
                                    : ctx.planNodes.constants.next().ofGeoHash(constant.getLongValue() >> (fromBits - toBits), targetType, pos);
                        }
                    }
                    throw fillTypeMismatch(fillPosition, fillType, targetType);
                }
                case ColumnType.BYTE -> ctx.planNodes.constants.next().ofByte(isText ? constant.getByte()
                        : isFloat ? SqlUtil.implicitCastFloatAsByte(constant.getFloat())
                          : isDouble ? SqlUtil.implicitCastDoubleAsByte(constant.getDouble())
                            : SqlUtil.implicitCastAsByte(nullAsZero(constant.getLong()), fillType), pos);
                case ColumnType.SHORT -> ctx.planNodes.constants.next().ofShort(isText ? constant.getShort()
                        : isFloat ? SqlUtil.implicitCastFloatAsShort(constant.getFloat())
                          : isDouble ? SqlUtil.implicitCastDoubleAsShort(constant.getDouble())
                            : SqlUtil.implicitCastAsShort(nullAsZero(constant.getLong()), fillType), pos);
                case ColumnType.INT -> ctx.planNodes.constants.next().ofInt(isText ? constant.getInt()
                        : isFloat ? SqlUtil.implicitCastFloatAsInt(constant.getFloat())
                          : isDouble ? SqlUtil.implicitCastDoubleAsInt(constant.getDouble())
                            : longAsInt(constant.getLong(), fillType), pos);
                case ColumnType.LONG -> ctx.planNodes.constants.next().ofLong(isText ? constant.getLong()
                        : isFloat ? SqlUtil.implicitCastFloatAsLong(constant.getFloat())
                          : SqlUtil.implicitCastDoubleAsLong(constant.getDouble()), pos);
                case ColumnType.FLOAT -> ctx.planNodes.constants.next().ofFloat(isText ? constant.getFloat()
                        : SqlUtil.implicitCastDoubleAsFloat(constant.getDouble()), pos);
                case ColumnType.DOUBLE -> ctx.planNodes.constants.next().ofDouble(constant.getDouble(), pos);
                case ColumnType.CHAR -> {
                    if (!isString) {
                        throw fillTypeMismatch(fillPosition, fillType, targetType);
                    }
                    yield ctx.planNodes.constants.next().ofChar(constant.getChar(), pos);
                }
                case ColumnType.DATE -> ctx.planNodes.constants.next().ofDate(
                        isString || ColumnType.isTimestamp(fillType) ? constant.getDate()
                                : isFloat ? SqlUtil.implicitCastFloatAsLong(constant.getFloat())
                                  : fromTag == ColumnType.CHAR ? SqlUtil.implicitCastCharAsType(constant.getChar(), targetType)
                                    : constant.getLong(),
                        pos
                );
                case ColumnType.IPv4 -> ctx.planNodes.constants.next().ofIPv4(constant.getIPv4(), pos);
                case ColumnType.LONG256 -> {
                    final CharSequence str = constant.getStr();
                    if (str == null || str.isEmpty()) {
                        yield ctx.planNodes.constants.next().ofLong256(Long256Impl.NULL_LONG256, pos);
                    }
                    SqlUtil.implicitCastStrAsLong256(str, fillLong256);
                    yield ctx.planNodes.constants.next().ofLong256(fillLong256, pos);
                }
                default -> throw fillTypeMismatch(fillPosition, fillType, targetType);
            };
        } catch (ImplicitCastException e) {
            throw SqlException.$(fillPosition, e.getFlyweightMessage());
        }
    }

    private static int longAsInt(long value, int fromType) {
        return value == Numbers.LONG_NULL ? Numbers.INT_NULL : SqlUtil.implicitCastAsInt(value, fromType);
    }

    private static long nullAsZero(long value) {
        return value == Numbers.LONG_NULL ? 0 : value;
    }

    private ExpressionNode sampleByComparison(OutputSchema input, CharSequence operator, ExpressionNode bound) {
        return ctx.binaryNode(ExpressionNode.OPERATION, operator, 0, sampleByTimestamp(input, 0), bound, 0);
    }

    /**
     * The OFFSET node the SAMPLE BY binds, see {@link #bindSampleByOffset}: none without an OFFSET, the default for a
     * NULL literal, and any other offset as written.
     */
    private ExpressionNode sampleByOffset(QueryModel source) {
        final ExpressionNode offset = source.getSampleByOffset();
        return offset != null && offset.type == ExpressionNode.CONSTANT && SqlKeywords.isNullKeyword(offset.token)
                ? SqlParser.ZERO_OFFSET : offset;
    }

    private ExpressionNode sampleByRangeBound(ExpressionNode bound, ExpressionNode timezone, int timestampType) {
        if (bound == null || timezone == null) {
            return bound;
        }
        final ExpressionNode utc = sampleByToUtc(bound, timezone);
        if (timestampType == ColumnType.TIMESTAMP_MICRO) {
            return utc;
        }
        return ctx.binaryNode(ExpressionNode.FUNCTION, "cast", 0, utc,
                ctx.bindingExpressions.next().of(ExpressionNode.CONSTANT, ColumnType.nameOf(timestampType), 0, bound.position), bound.position);
    }

    /**
     * A reference to the SAMPLE BY timestamp of the input.
     */
    private ColumnExpression sampleByTimestampColumn(OutputSchema input, int position) {
        final int index = sampleByTimestampIndex(input);
        return ctx.planNodes.columns.next().of(input.getColumnId(index), input.getColumnType(index), position);
    }

    private ExpressionNode sampleByTimezone(QueryModel source) {
        final ExpressionNode timezone = source.getSampleByTimezoneName();
        return timezone != null && !SqlKeywords.isUTC(timezone.token) ? timezone : null;
    }

    private ExpressionNode sampleByToUtc(ExpressionNode value, ExpressionNode timezone) {
        return ctx.binaryNode(ExpressionNode.FUNCTION, "to_utc", 0, value, timezone, value.position);
    }

    /**
     * The time zone of the SAMPLE BY of {@code source}, as {@code sampleBy} holds it bound; null for none and for UTC.
     */
    private BoundExpression sampleByZone(QueryModel source, GroupingPlan sampleBy) {
        return sampleByTimezone(source) == null ? null : sampleBy.getTimezone();
    }

    private int subsampleTimestamp(LogicalPlan plan) {
        final OutputSchema output = plan.getOutput();
        switch (plan) {
            case ProjectPlan project -> {
                if (project.hasTimestampDeclaration()) {
                    return output.getTimestampColumnId();
                }
                final int inputId = subsampleTimestamp(project.getChild());
                for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                    if (project.getExpressions().getQuick(i) instanceof ColumnExpression column
                            && column.isDirectReference() && column.getColumnId() == inputId) {
                        return output.getColumnId(i);
                    }
                }
                return -1;
            }
            case AggregatePlan aggregate -> {
                final int inputId = subsampleTimestamp(aggregate.getChild());
                for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
                    if (aggregate.getGroupingExpressions().getQuick(i) instanceof ColumnExpression column
                            && column.isDirectReference() && column.getColumnId() == inputId) {
                        return output.getColumnId(i);
                    }
                }
                return -1;
            }
            case SortPlan _ -> {
                return output.getTimestampColumnId() >= 0 ? output.getTimestampColumnId() : subsampleTimestamp(plan.inputAt(0));
            }
            case DistinctPlan _, FilterPlan _, LimitPlan _, WindowPlan _ -> {
                final int id = subsampleTimestamp(plan.inputAt(0));
                return output.getColumnIndexById(id) < 0 ? -1 : id;
            }
            default -> {
                return output.getTimestampColumnId();
            }
        }
    }

    private int subsampleValueIndex(ExpressionNode value, OutputSchema output) throws SqlException {
        if (value.type != ExpressionNode.LITERAL) {
            if (value.type == ExpressionNode.CONSTANT) {
                throw SqlException.$(value.position, "SUBSAMPLE value argument must be a column name, not a constant");
            }
            if (value.type == ExpressionNode.BIND_VARIABLE) {
                throw SqlException.$(value.position, "SUBSAMPLE value argument must be a column name, not a bind variable");
            }
            throw SqlException.$(value.position,
                    "SUBSAMPLE value argument must be a column name; alias the expression in the SELECT list and reference the alias");
        }
        int index = output.getColumnIndexQuiet(value.token);
        if (index < 0) {
            index = output.getColumnIndexQuiet(SqlUtil.protectColumnAlias(ctx.characterStore, value.token));
        }
        if (index >= 0) {
            return index;
        }
        if (FunctionBinder.qualifierEnd(value, output) >= 0) {
            throw SqlException.$(value.position,
                    "qualified column names are not supported in SUBSAMPLE arguments; use the unqualified SELECT list name");
        }
        throw SqlException.$(value.position, "column not found in SELECT list: ").put(value.token);
    }

    /**
     * True when the plan delivers its rows by a descending sort, which loses the designated timestamp as an input of a
     * SAMPLE BY.
     */
    private static boolean isDescendingInput(LogicalPlan plan) {
        while (plan instanceof ProjectPlan || plan instanceof FilterPlan || plan instanceof LimitPlan) {
            plan = plan.inputAt(0);
        }
        return plan instanceof SortPlan sort && sort.getDirections().getQuick(0) == SortDirection.DESCENDING;
    }

    /**
     * The number of aggregates that take a FILL value: gap rows repeat a GROUPING call, as they repeat a grouping key.
     */
    private static int fillValueCount(ObjList<FunctionExpression> aggregates) {
        int count = 0;
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (!LogicalPlans.isGroupingCall(aggregates.getQuick(i))) {
                count++;
            }
        }
        return count;
    }

    private void validateFill(
            ObjList<FunctionExpression> aggregates, ObjList<ExpressionNode> aggregateNodes, ObjList<ExpressionNode> fill
    ) throws SqlException {
        final int fillCount = fill.size();
        if (configuration.isValidateSampleByFillType()) {
            if (fillCount > 1 && fillCount < fillValueCount(aggregates)) {
                boolean hasNone = false;
                for (int i = 0; i < fillCount; i++) {
                    hasNone |= SqlKeywords.isNoneKeyword(fill.getQuick(i).token);
                }
                if (!hasNone) {
                    throw SqlException.$(fill.getQuick(0).position, "not enough fill values");
                }
            }
            int fillIndex = 0;
            for (int i = 0, n = aggregates.size(); i < n; i++) {
                if (!LogicalPlans.isGroupingCall(aggregates.getQuick(i))) {
                    final ExpressionNode fillValue = fill.getQuick(Math.min(fillIndex++, fillCount - 1));
                    ctx.functionBinder.validateSampleByFill(aggregates.getQuick(i), fillValue.token,
                            fillValue.position, aggregateNodes.getQuick(i));
                }
            }
        }
        if (fillCount > 1) {
            for (int i = 0; i < fillCount; i++) {
                final ExpressionNode expression = fill.getQuick(i);
                if (SqlKeywords.isNoneKeyword(expression.token)) {
                    throw SqlException.$(expression.position, "FILL(NONE) cannot be combined with other fill values");
                }
            }
        }
    }

    /**
     * Fails at the time zone of the SAMPLE BY when it is a constant that names no zone.
     */
    private void validateSampleByTimezone(BoundExpression timezone, int timestampType)
            throws SqlException {
        if (timezone instanceof ConstantExpression constant) {
            final CharSequence name = constant.getStr();
            if (name != null) {
                try {
                    ColumnType.getTimestampDriver(timestampType).getTimezoneRules(DateLocaleFactory.EN_LOCALE, name);
                } catch (CairoException e) {
                    throw SqlException.$(timezone.getPosition(), e.getFlyweightMessage());
                }
            }
        }
    }

    private void validateSampleByQuery(QueryModel model, QueryModel source, OutputSchema input) throws SqlException {
        final int timestampIndex = sampleByTimestampIndex(input);
        final ExpressionNode sampleBy = source.getSampleBy();
        if (timestampIndex < 0 && (source.getSampleByFrom() != null || source.getSampleByTo() != null)) {
            throw SqlException.$(sampleBy.position, "Sample by requires a designated TIMESTAMP");
        }
        if (source.getGroupByPosition() > 0) {
            // The error points at the first key when the key follows GROUP BY in the same text, and at
            // GROUP BY otherwise. The variables a client declares outside the text read as a DECLARE
            // block ahead of it, though their positions lie past it, see SqlParser.isInQueryVariables().
            // So a key that one of them supplies to the statement points at GROUP BY, and one that
            // follows GROUP BY in a sub-query a variable holds points at the key.
            final ObjList<ExpressionNode> groupBy = source.getGroupBy();
            final int groupByPosition = source.getGroupByPosition();
            final int keyPosition = groupBy.size() > 0 ? groupBy.getQuick(0).position : -1;
            final boolean isKeyInVariables = SqlParser.isInQueryVariables(keyPosition);
            final boolean isGroupByInVariables = SqlParser.isInQueryVariables(groupByPosition);
            final int errorPosition = keyPosition > groupByPosition && isKeyInVariables == isGroupByInVariables
                    ? keyPosition
                    : groupByPosition;
            throw SqlException.$(errorPosition, "SELECT query must not contain both GROUP BY and SAMPLE BY");
        }
        boolean hasAggregate = false;
        ExpressionNode wildcard = null;
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode expression = ctx.selectAst(model, i);
            if (wildcard == null && expression.isWildcard()) {
                wildcard = expression;
            }
            hasAggregate |= ctx.hasAggregate(expression) || expression.type == ExpressionNode.FUNCTION
                    && ctx.functionFactoryCache.isGroupBy(expression.token);
        }
        if (wildcard != null && timestampIndex > -1 && !requiresSampleByCursorAlignment(source)) {
            throw SqlException.$(wildcard.position, "wildcard column select is not allowed in sample-by queries");
        }
        if (!hasAggregate) {
            throw SqlException.$(sampleBy.position, "at least one aggregation function must be present in 'select' clause");
        }
        if (timestampIndex < 0) {
            throw SqlException.$(source.hasGroupingSets() ? groupingSetsSourcePosition(source) : source.getModelPosition(), source.getJoinModels().size() > 1
                    ? "TIMESTAMP column is required but not provided"
                    : "base query does not provide designated TIMESTAMP column");
        }
        if (wildcard != null) {
            throw SqlException.$(wildcard.position, "wildcard column select is not allowed in sample-by queries");
        }
    }

    private void validateSdtCompdev(ExpressionNode compdev, SqlExecutionContext executionContext) throws SqlException {
        try {
            FunctionBinder.validateSubsampleSdtCompdev(ctx.functionBinder.bindStandalone(compdev, executionContext), compdev.position);
        } catch (SqlException e) {
            if (SubsampleValidator.hasUnresolvableSdtCompdevReference(compdev, executionContext)) {
                throw SqlException.$(compdev.position, "SUBSAMPLE sdt requires a constant, non-negative finite compdev");
            }
            throw e;
        }
    }

    /**
     * A {@link FillPlan} above the aggregate fills the gaps: any FILL other than NONE, in both SAMPLE BY
     * shapes. Only a FILL that interpolates stays in the SAMPLE BY cursor.
     */
    static boolean hasFill(QueryModel source) {
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        return fill.size() > 1 || fill.size() == 1 && !SqlKeywords.isNoneKeyword(fill.getQuick(0).token);
    }

    /**
     * True when every FILL value is NONE, which emits no gap row even where FILL lists several and fails to bind.
     */
    static boolean isEveryFillNone(QueryModel source) {
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        for (int i = 0, n = fill.size(); i < n; i++) {
            if (!SqlKeywords.isNoneKeyword(fill.getQuick(i).token)) {
                return false;
            }
        }
        return true;
    }

    static boolean isFillPlanned(QueryModel source) {
        return hasFill(source) && !hasLinearFill(source);
    }

    /**
     * The index of the first argument of the SUBSAMPLE call whose value the binder validates, the target and then the
     * cadence seed, that reads a sub-query, or -1 when none does. Such an argument binds only with the window call,
     * which validates it and every validated argument after it; the binder validates the arguments before it on their
     * own.
     */
    static int pendingSubsampleArgument(ExpressionNode subsample, SubsampleMethod method) {
        final int targetIndex = method.isPositionOnly() ? 0 : 1;
        for (int i = targetIndex, n = method == SubsampleMethod.CADENCE ? subsample.paramCount : targetIndex + 1; i < n; i++) {
            if (hasSubQuery(subsample.args.getQuick(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The FILL values follow the grouping's aggregates by position. The fill steps over the grid of the grouping, in
     * its time zone for a stride of a day or more, from the range and with the offset the grouping binds, see
     * {@link #bindSampleBy}.
     */
    FillPlan bindFill(
            QueryModel source, GroupingPlan aggregate, ObjList<ExpressionNode> aggregateNodes, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope.SampleByScope sampleBy = ctx.scope().sampleBy();
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        final int fillCount = fill.size();
        validateFill(aggregate.getAggregates(), aggregateNodes, fill);
        sampleBy.fillBindings.clear();
        for (int i = 0; i < fillCount; i++) {
            final ExpressionNode expression = fill.getQuick(i);
            sampleBy.fillBindings.add(SqlKeywords.isPrevKeyword(expression.token) ? null : bindFillValue(expression, executionContext));
        }
        final ExpressionNode period = source.getSampleBy();
        final FillPlan plan = ctx.planNodes.fills.next().of(aggregate, period.position);
        final OutputSchema output = aggregate.getOutput();
        final int timestampIndex = aggregate.getBucketKeyIndex();
        plan.setTimestampColumnId(output.getColumnId(timestampIndex));
        final int timestampType = output.getColumnType(timestampIndex);
        plan.setPeriod(aggregate.getStride(), aggregate.getPeriodUnit(), aggregate.getPeriodUnitPosition());
        final BoundExpression timezone = sampleByZone(source, aggregate);
        final boolean isSubDay = CommonUtils.isSubDayUnit(plan.getPeriodUnit());
        final BoundExpression from = sampleBy.from;
        final BoundExpression to = sampleBy.to;
        if (isSubDay && timezone != null) {
            plan.setFrom(from == null ? null : bindSampleByUtc(from, timezone, timestampType, executionContext));
            plan.setTo(to == null ? null : bindSampleByUtc(to, timezone, timestampType, executionContext));
        } else {
            plan.setFrom(from);
            plan.setTo(to);
        }
        if (!isSubDay && timezone != null) {
            plan.setTimezone(timezone);
        }
        final ExpressionNode offset = sampleByOffset(source);
        if ((timezone == null || isSubDay && from != null || !isSubDay) && offset != null && offset != SqlParser.ZERO_OFFSET) {
            plan.setOffset(aggregate.getOffset());
        }
        final ObjList<FunctionExpression> aggregates = aggregate.getAggregates();
        final boolean isBroadcast = fillCount < fillValueCount(aggregates);
        if (isBroadcast) {
            final ExpressionNode only = fillCount == 1 ? fill.getQuick(0) : null;
            if (only != null && SqlKeywords.isPrevKeyword(only.token) && only.type != ExpressionNode.LITERAL) {
                validateFillPrev(only);
                throw SqlException.$(only.position, "FILL(PREV(").put(only.rhs.token)
                        .put(")) cannot be broadcast across aggregates; specify one fill value per aggregate");
            }
            if (only == null || !(SqlKeywords.isPrevKeyword(only.token) && only.type == ExpressionNode.LITERAL
                    || SqlKeywords.isNullKeyword(only.token) || only.type == ExpressionNode.CONSTANT || isSignedFillLiteral(only))) {
                throw SqlException.$(fill.getQuick(0).position, "not enough fill values");
            }
        }
        final int keyCount = aggregate.getGroupingExpressions().size();
        int nextFillIndex = 0;
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final int targetId = output.getColumnId(keyCount + i);
            if (LogicalPlans.isGroupingCall(aggregates.getQuick(i))) {
                plan.getTargetColumnIds().add(targetId);
                plan.getModes().add(FillMode.KEY);
                plan.getValues().add(null);
                plan.getSourceColumnIds().add(-1);
                plan.getTokens().add(aggregates.getQuick(i).getName());
                continue;
            }
            final int fillIndex = isBroadcast ? 0 : nextFillIndex++;
            final ExpressionNode expression = fill.getQuick(fillIndex);
            final int targetType = output.getColumnType(keyCount + i);
            FillMode mode = FillMode.VALUE;
            int sourceId = -1;
            int sourcePosition;
            CharSequence token = fillToken(expression);
            if (SqlKeywords.isPrevKeyword(expression.token)) {
                validateFillPrev(expression);
                mode = FillMode.PREV;
                if (expression.type == ExpressionNode.FUNCTION) {
                    token = expression.rhs.token;
                    sourcePosition = expression.rhs.position;
                    int sourceIndex = -1;
                    for (int k = 0, count = output.getColumnCount(); k < count; k++) {
                        if (isNameSpelling(token, output.getColumnName(k))) {
                            sourceIndex = k;
                            break;
                        }
                    }
                    if (sourceIndex < 0) {
                        throw SqlException.$(sourcePosition, "PREV(col): column not found in output: ").put(token);
                    }
                    if (sourceIndex == timestampIndex) {
                        throw SqlException.$(sourcePosition, "PREV cannot reference the designated timestamp column");
                    }
                    sourceId = output.getColumnId(sourceIndex);
                    if (sourceId != targetId) {
                        mode = FillMode.PREV_COLUMN;
                        validateFillPrevType(targetType, output.getColumnType(sourceIndex), token, sourcePosition);
                    }
                }
            } else if (SqlKeywords.isNullKeyword(expression.token)) {
                mode = FillMode.NULL;
                validateFillNull(targetType, expression.position);
            }
            plan.getTargetColumnIds().add(targetId);
            plan.getModes().add(mode);
            plan.getValues().add(mode == FillMode.VALUE
                    ? bindFillConstant(sampleBy.fillBindings.getQuick(fillIndex), targetType, token, expression.position, executionContext) : null);
            plan.getSourceColumnIds().add(sourceId);
            plan.getTokens().add(token);
        }
        final IntList targetIds = plan.getTargetColumnIds();
        for (int i = 0, n = targetIds.size(); i < n; i++) {
            if (plan.getModes().getQuick(i) == FillMode.PREV_COLUMN) {
                FillMode sourceMode = FillMode.PREV;
                for (int k = 0; k < n; k++) {
                    if (targetIds.getQuick(k) == plan.getSourceColumnIds().getQuick(i)) {
                        sourceMode = plan.getModes().getQuick(k);
                        break;
                    }
                }
                if (sourceMode == FillMode.PREV_COLUMN) {
                    throw SqlException.$(fill.getQuick(i).position,
                            "FILL(PREV) chains are not supported: source column is itself a cross-column PREV");
                }
                if (sourceMode == FillMode.NULL || sourceMode == FillMode.VALUE) {
                    throw SqlException.$(fill.getQuick(i).position,
                            "FILL(PREV) cannot reference a column that is itself filled with a constant");
                }
            }
        }
        plan.deriveOutput();
        return plan;
    }

    /**
     * Grouping sets lower a SAMPLE BY to a GROUP BY over the bucket, which needs a calendar grid known at compile time,
     * and fill the rows of each set apart, which leaves no previous row to read for PREV and LINEAR.
     */
    void validateGroupingSets(QueryModel source) throws SqlException {
        final ExpressionNode sampleBy = source.getSampleBy();
        if (source.getSampleByOffset() == null) {
            throw SqlException.$(sampleBy.position, "SAMPLE BY with grouping sets requires calendar alignment");
        }
        if (source.getSampleByUnit() != null) {
            throw SqlException.$(sampleBy.position, "SAMPLE BY with grouping sets requires a constant interval");
        }
        final ExpressionNode from = source.getSampleByFrom();
        if (from != null && from.type != ExpressionNode.CONSTANT) {
            throw SqlException.$(from.position, "non-literal FROM bounds are not supported with SAMPLE BY grouping sets");
        }
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        for (int i = 0, n = fill.size(); i < n; i++) {
            final ExpressionNode value = fill.getQuick(i);
            if (SqlKeywords.isPrevKeyword(value.token) || SqlKeywords.isLinearKeyword(value.token)) {
                throw SqlException.$(value.position, "FILL(PREV) and FILL(LINEAR) are not supported with ROLLUP, CUBE, or GROUPING SETS");
            }
        }
    }

    /**
     * The bucket a stream GROUP BY under the FILL(LINEAR) of {@code source} groups by, see {@link SampleByPlan#getBucket()}:
     * timestamp_floor of the period literal over the input's timestamp.
     */
    private BoundExpression bindLinearBucket(QueryModel source, OutputSchema input, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode sampleBy = source.getSampleBy();
        final ConstantExpression period = ctx.planNodes.constants.next().ofString(Chars.toString(sampleBy.token), sampleBy.position).markLiteral(null);
        return ctx.functionBinder.bindCall("timestamp_floor", sampleBy.position, period,
                sampleByTimestampColumn(input, sampleBy.position), input, executionContext);
    }

    /**
     * The bucket the SAMPLE BY of {@code source} groups by, with its grid recorded on {@code sampleBy}: the
     * timestamp_floor_utc call of {@link #bindSampleByFloor} or, for a clause only the SAMPLE BY cursor computes, the
     * timestamp itself, which the cursor buckets on the stride the clause states as it reads the rows.
     */
    private BoundExpression bindSampleByBucket(
            QueryModel source, OutputSchema input, GroupingPlan sampleBy, BoundExpression from, boolean isCursorRequired,
            int timestampType, SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode period = source.getSampleBy();
        final ExpressionNode unit = source.getSampleByUnit();
        if (unit == null && !isCursorRequired) {
            return bindSampleByFloor(source, input, sampleBy, from, timestampType, executionContext);
        }
        final int position;
        if (unit != null) {
            final BoundExpression bound = ctx.functionBinder.bind(period, ctx.emptySchema, null, executionContext);
            if (!(bound instanceof ConstantExpression constant)
                    || bound.getDataType() != ColumnType.INT && bound.getDataType() != ColumnType.LONG) {
                throw SqlException.$(period.position, "sample by period must be a constant expression of INT or LONG type");
            }
            final long stride = constant.getDataType() == ColumnType.INT ? Numbers.intToLong((int) constant.getLongValue()) : constant.getLongValue();
            sampleBy.setPeriod(null, stride, period.position, unit.token.charAt(0), unit.position);
            position = period.position;
        } else {
            setPeriodLiteral(sampleBy, period);
            position = sampleBy.getPeriodUnitPosition();
        }
        TimestampSamplerFactory.validateStride(timestampType, sampleBy.getStride(), sampleBy.getPeriodUnit(), period.position);
        TimestampSamplerFactory.getSampleByInstance(ColumnType.getTimestampDriver(timestampType), sampleBy.getStride(),
                sampleBy.getPeriodUnit(), position);
        return sampleByTimestampColumn(input, period.position);
    }

    /**
     * The timestamp_floor_utc call that buckets the input's timestamp on the grid of the SAMPLE BY of {@code source}:
     * the period, and the offset, the FROM origin and the time zone {@code sampleBy} and {@code from} hold bound.
     * Records the period on {@code sampleBy}.
     */
    private BoundExpression bindSampleByFloor(
            QueryModel source, OutputSchema input, GroupingPlan sampleBy, BoundExpression from, int timestampType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode period = source.getSampleBy();
        final boolean isSubDay = isSubDayPeriod(period);
        final BoundExpression timezone = sampleByZone(source, sampleBy);
        // only calendar alignment buckets by a floor, and it always states an offset
        assert sampleBy.getOffset() != null;
        assert from == null || from instanceof ConstantExpression : "a FROM other than a constant literal requires the SAMPLE BY cursor";
        final BoundExpression origin = from == null ? ctx.planNodes.constants.next().ofNull(period.position)
                : isSubDay && timezone != null ? bindSampleByUtc(from, timezone, timestampType, executionContext) : from;
        final ObjList<BoundExpression> arguments = ctx.functionBinder.getCallArguments();
        final int base = arguments.size();
        arguments.add(ctx.planNodes.constants.next().ofString(Chars.toString(period.token), period.position).markLiteral(null));
        arguments.add(sampleByTimestampColumn(input, period.position));
        arguments.add(origin);
        arguments.add(sampleBy.getOffset());
        arguments.add(timezone != null && !(isSubDay && from != null) ? timezone : ctx.planNodes.constants.next().ofNull(period.position));
        final BoundExpression bucket = ctx.functionBinder.bindCall("timestamp_floor_utc", period.position, base, input, executionContext);
        setPeriodLiteral(sampleBy, period);
        // the bucket floors any stride, while a fill steps through its buckets, which a microsecond timestamp cannot do
        // in a stride of a fraction of a microsecond
        if (isFillPlanned(source)) {
            TimestampSamplerFactory.validateStride(timestampType, sampleBy.getStride(), sampleBy.getPeriodUnit(), period.position);
        }
        TimestampSamplerFactory.getInstance(ColumnType.getTimestampDriver(bucket.getDataType()), sampleBy.getStride(), sampleBy.getPeriodUnit(),
                sampleBy.getPeriodUnitPosition());
        return bucket;
    }

    /**
     * Binds the SAMPLE BY of {@code source} over {@code sourcePlan} onto {@code sampleBy}, the grouping it lowers to,
     * before the grouping takes its input, and returns the bucket the grouping groups by, see
     * {@link #bindSampleByBucket}. Records the grid and the facts from which the optimiser picks the operator; a
     * {@link SampleByPlan} also takes the range and the reads the cursor needs. The time zone, the offset and the range
     * bounds bind once, here, as constants that read no column; the bucket and the fill read them as bound.
     */
    BoundExpression bindSampleBy(
            QueryModel model, QueryModel source, LogicalPlan sourcePlan, GroupingPlan sampleBy, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope.SampleByScope sampleByScope = ctx.scope().sampleBy();
        final OutputSchema input = sourcePlan.getOutput();
        boolean isCursorRequired = requiresSampleByCursorAlignment(source);
        // A grouping over the bucket buckets the timestamp a NULL-extending join designates none of; the cursor, which
        // reads the rows in the order of their buckets, buckets only a designated one.
        sampleByScope.timestampColumnId = isCursorRequired ? input.getTimestampColumnId() : bucketTimestampColumnId(sourcePlan);
        validateSampleByQuery(model, source, input);
        if (source.hasGroupingSets() && isDescendingInput(sourcePlan)) {
            throw SqlException.$(groupingSetsSourcePosition(source), "base query does not provide designated TIMESTAMP column");
        }
        final int timestampType = input.getColumnType(sampleByTimestampIndex(input));
        markTimestampSubqueries(source, timestampType);
        final BoundExpression from = bindSampleByBound(source.getSampleByFrom(), timestampType, FROM_BOUND_ERROR, executionContext);
        final BoundExpression to = bindSampleByBound(source.getSampleByTo(), timestampType, TO_BOUND_ERROR, executionContext);
        sampleByScope.from = from;
        sampleByScope.to = to;
        sampleBy.setTimezone(bindSampleByParameter(source.getSampleByTimezoneName(), ColumnType.STRING, executionContext));
        validateRuntimeConstant(sampleBy.getTimezone(), ColumnType.STRING, TIMEZONE_ERROR);
        validateSampleByTimezone(sampleBy.getTimezone(), timestampType);
        if (!isCursorRequired && hasRuntimeZonedOrigin(source, sampleBy)) {
            // the bucket floors from a constant origin, while the cursor converts FROM with the zone execution reads
            if (source.hasGroupingSets()) {
                throw SqlException.$(sampleBy.getTimezone().getPosition(),
                        "non-constant TIME ZONE with a sub-day FROM is not supported with SAMPLE BY grouping sets");
            }
            if (input.getTimestampColumnId() < 0) {
                throw SqlException.$(source.getSampleBy().position, "Sample by requires a designated TIMESTAMP");
            }
            isCursorRequired = true;
        }
        sampleBy.setOffset(bindSampleByOffset(sampleByOffset(source), executionContext));
        sampleBy.setTimestampColumnId(sampleByScope.timestampColumnId);
        final BoundExpression bucket = bindSampleByBucket(source, input, sampleBy, from, isCursorRequired, timestampType, executionContext);
        if (sampleBy instanceof SampleByPlan sample) {
            sample.setFrom(from);
            sample.setTo(to);
            // LATEST ON names its timestamp without declaring the sampled input's order.
            sample.setTimestampRequired(source.getTimestamp() == null || !source.isExplicitTimestamp() && source.getLatestBy().size() > 0);
            sample.setJoinInput(source.getJoinModels().size() > 1);
            sample.setFillInput(isFillPlanned(source));
            if (hasLinearFill(source) && source.getSampleByUnit() == null && source.getSampleByOffset() != null && from == null && to == null
                    && isFixedWidthUnit(sample.getPeriodUnit()) && isUtcCalendar(sample)) {
                sample.setBucket(bindLinearBucket(source, input, executionContext));
            }
        }
        setSampleByFacts(source, sourcePlan, sampleBy, isCursorRequired, timestampType);
        return bucket;
    }

    /**
     * The FILL values follow the SAMPLE BY's aggregates by position.
     */
    void bindSampleByFill(
            QueryModel source, SampleByPlan plan, ObjList<ExpressionNode> aggregateNodes, SqlExecutionContext executionContext
    ) throws SqlException {
        if (!hasLinearFill(source)) {
            return;
        }
        final ObjList<ExpressionNode> fill = source.getSampleByFill();
        for (int i = 0, n = fill.size(); i < n; i++) {
            final ExpressionNode value = fill.getQuick(i);
            final FillMode mode = SqlKeywords.isNoneKeyword(value.token) ? FillMode.NONE
                    : SqlKeywords.isPrevKeyword(value.token) ? FillMode.PREV
                      : SqlKeywords.isNullKeyword(value.token) ? FillMode.NULL
                        : SqlKeywords.isLinearKeyword(value.token) ? FillMode.LINEAR : FillMode.VALUE;
            plan.getFillModes().add(mode);
            plan.getFillValues().add(mode == FillMode.VALUE ? bindFillValue(value, executionContext) : null);
        }
        final ObjList<FunctionExpression> aggregates = plan.getAggregates();
        validateFill(aggregates, aggregateNodes, fill);
        final int fillCount = fill.size();
        for (int k = 0, n = Math.min(fillCount, aggregates.size()); k < n; k++) {
            final ExpressionNode value = fill.getQuick(k);
            final BoundExpression bound = plan.getFillValues().getQuick(k);
            if (bound != null) {
                plan.getFillValues().setQuick(k, bindFillConstant(bound, aggregates.getQuick(k).getDataType(), fillToken(value), value.position, executionContext));
            } else if (SqlKeywords.isNullKeyword(value.token)) {
                for (int i = fillCount == 1 ? 0 : k, m = fillCount == 1 ? aggregates.size() : k + 1; i < m; i++) {
                    validateFillNull(aggregates.getQuick(i).getDataType(), value.position);
                }
            }
        }
        final OutputSchema output = plan.getOutput();
        final int keyCount = plan.getGroupingExpressions().size();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (plan.isNonNullSymbolFillValue(i)) {
                output.setSymbolTableStatic(keyCount + i, false);
            }
        }
        if (fillCount < 2) {
            return;
        }
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!(keys.getQuick(i) instanceof ColumnExpression column) || column.getColumnId() != plan.getTimestampColumnId()) {
                throw SqlException.position(0).put("linear interpolation is not supported when using fill values for keyed sample by expression");
            }
        }
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (i == fillCount) {
                throw SqlException.position(fill.getQuick(fillCount - 1).position)
                        .put("insufficient fill values for SAMPLE BY FILL: expected ")
                        .put(n)
                        .put(" values but only ")
                        .put(fillCount)
                        .put(" provided");
            }
            final int type = aggregates.getQuick(i).getDataType();
            if (SqlKeywords.isNullKeyword(fill.getQuick(i).token) && GroupByUtils.nullFillConstant(type) == null) {
                throw SqlException.$(aggregates.getQuick(i).getPosition(), "Unsupported type: ").put(ColumnType.nameOf(type));
            }
        }
    }

    LogicalPlan bindSampleByRange(QueryModel source, LogicalPlan input, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode from = source.getSampleByFrom();
        final ExpressionNode to = source.getSampleByTo();
        if (from == null && to == null) {
            return input;
        }
        final ExpressionNode timezone = sampleByTimezone(source);
        final int timestampType = input.getOutput().getColumnType(sampleByTimestampIndex(input.getOutput()));
        final BoundExpression predicate;
        if (timezone == null) {
            final ExpressionNode lo = from == null ? null : sampleByComparison(input.getOutput(), ">=", from);
            final ExpressionNode hi = to == null ? null : sampleByComparison(input.getOutput(), "<", to);
            predicate = binder.bindPredicate(ctx.combinePredicates(lo, hi), input, source, executionContext);
        } else if (to == null) {
            predicate = bindSampleByRangeComparison(input, source, ">=", sampleByRangeBound(from, timezone, timestampType), executionContext);
        } else {
            final BoundExpression lo = from == null ? null
                    : bindSampleByRangeComparison(input, source, ">=", sampleByRangeBound(from, timezone, timestampType), executionContext);
            final BoundExpression hi = bindSampleByRangeComparison(input, source, "<", sampleByRangeBound(to, timezone, timestampType), executionContext);
            predicate = lo == null ? hi : ctx.expressionRewriter.combineConjunction(lo, hi, hi.getPosition());
        }
        return ctx.planNodes.filters.next().of(input, predicate, predicate.getPosition());
    }

    LogicalPlan bindSubsample(
            LogicalPlan input, LogicalPlan sourcePlan, QueryModel source, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final ExpressionNode subsample = source.getSubsample();
        final SubsampleMethod method = validateSubsampleCall(subsample);
        final boolean isCadence = method == SubsampleMethod.CADENCE;
        final boolean isPositionOnly = method.isPositionOnly();
        final boolean isSdt = method == SubsampleMethod.SDT;
        final OutputSchema output = input.getOutput();
        final int timestampId = subsampleTimestamp(input);
        final int timestampIndex = output.getColumnIndexById(timestampId);
        int valueIndex = -1;
        if (!isPositionOnly && !isSdt) {
            valueIndex = subsampleValueIndex(subsample.args.getQuick(0), output);
        }
        if (timestampIndex < 0 || !output.isVisible(timestampIndex)) {
            throw subsampleTimestampMissing(source, sourcePlan);
        }
        if (isSdt) {
            valueIndex = subsampleValueIndex(subsample.args.getQuick(0), output);
        } else if (!isPositionOnly) {
            SubsampleValidator.validateNumericType(output.getColumnType(valueIndex), subsample.args.getQuick(0).position);
        }
        final int targetIndex = isPositionOnly ? 0 : 1;
        final ExpressionNode target = subsample.args.getQuick(targetIndex);
        if (!isSdt && target.type == ExpressionNode.LITERAL) {
            throw SqlException.$(target.position, isCadence ? "stride" : "target point count")
                    .put(" must be a constant or bind variable");
        }
        final ExpressionNode seed = isCadence && subsample.paramCount == 2 ? subsample.args.getQuick(1) : null;
        if (seed != null && seed.type == ExpressionNode.LITERAL) {
            throw SqlException.$(seed.position, "seed must be a constant, bind variable, or NULL");
        }
        final int pendingIndex = pendingSubsampleArgument(subsample, method);
        if (pendingIndex != targetIndex) {
            if (isSdt) {
                validateSdtCompdev(target, executionContext);
            } else {
                FunctionBinder.validateSubsamplePositionTarget(ctx.functionBinder.bindStandalone(target, executionContext), target.position, isCadence);
            }
            if (seed != null && pendingIndex < 0) {
                FunctionBinder.validateSubsampleCadenceSeed(ctx.functionBinder.bindStandalone(seed, executionContext), seed.position);
            }
        }
        final CharSequence timestampName = SqlUtil.protectColumnAlias(ctx.characterStore, output.getColumnName(timestampIndex));
        final ExpressionNode call = ctx.bindingExpressions.next().of(ExpressionNode.FUNCTION,
                subsample.token, 0, subsample.position);
        call.paramCount = isPositionOnly ? subsample.paramCount : subsample.paramCount + 1;
        if (!isPositionOnly) {
            if (method == SubsampleMethod.LTTB && subsample.paramCount == 3) {
                call.args.add(ExpressionNode.deepClone(ctx.bindingExpressions, subsample.args.getQuick(2)));
            }
            call.args.add(ExpressionNode.deepClone(ctx.bindingExpressions, target));
            call.args.add(ctx.bindingExpressions.next().ofColumn(
                    SqlUtil.protectColumnAlias(ctx.characterStore, output.getColumnName(valueIndex)), subsample.args.getQuick(0).position));
            call.args.add(ctx.bindingExpressions.next().ofColumn(timestampName, subsample.position));
        } else if (call.paramCount == 1) {
            call.rhs = ExpressionNode.deepClone(ctx.bindingExpressions, target);
        } else {
            call.lhs = ExpressionNode.deepClone(ctx.bindingExpressions, target);
            call.rhs = ExpressionNode.deepClone(ctx.bindingExpressions, seed);
        }
        final WindowExpression syntax = ctx.windowSyntax.next();
        syntax.setSubsampleKeepFlag(true);
        syntax.setPendingSubsample(subsample, source.getSubsamplePosition(), subsampleTimestamp(sourcePlan) >= 0);
        syntax.addOrderBy(ctx.bindingExpressions.next().ofColumn(timestampName, subsample.position),
                QueryModel.ORDER_DIRECTION_ASCENDING);
        call.windowExpression = syntax;
        windowBinder.normalizeWindowFrame(syntax, executionContext);
        final WindowSpec spec = windowBinder.newSpec(syntax, executionContext);
        spec.addOrderBy(timestampId, SortDirection.ASCENDING, output.getColumnName(timestampIndex), subsample.position);
        final FunctionExpression function;
        try {
            function = windowBinder.bindWindowFunction(call, spec, output, source, executionContext);
        } catch (SqlException e) {
            if (isSdt && SubsampleValidator.hasUnresolvableSdtCompdevReference(target, executionContext)) {
                throw SqlException.$(target.position, "SUBSAMPLE sdt requires a constant, non-negative finite compdev");
            }
            throw e;
        }
        final WindowPlan window = ctx.planNodes.windowPlans.next().of(input, subsample.position);
        final int keepId = ctx.planNodes.nextColumnId();
        window.getFunctions().add(function);
        window.getSpecs().add(spec);
        window.getFunctionColumnIds().add(keepId);
        window.getOutput().copyFrom(output);
        scope.resetAliases(output);
        window.getOutput().add(keepId, ctx.createOutputName("__keep_subsample"), ColumnType.BOOLEAN, false);
        final ProjectPlan project = ctx.keepRows(window, subsample.position);
        ctx.stopTimestampIntrinsics(project.getOutput());
        return project;
    }

    boolean hasSubsampleTimestampProjection(QueryModel model, QueryModel source, LogicalPlan sourcePlan) {
        final OutputSchema output = sourcePlan.getOutput();
        final int timestampId = subsampleTimestamp(sourcePlan);
        final int timestampIndex = timestampId < 0 ? -1 : output.getColumnIndexById(timestampId);
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final ExpressionNode expression = ctx.selectAst(model, i);
            if (expression.type != ExpressionNode.LITERAL) {
                continue;
            }
            if (expression.isWildcard()) {
                if (timestampIndex < 0 || isWildcardColumn(expression, output, timestampIndex, sourceAlias(source))) {
                    return true;
                }
            } else if (timestampIndex >= 0 && FunctionBinder.findColumn(expression, output, sourceAlias(source)) == timestampIndex) {
                return true;
            }
        }
        return false;
    }

    boolean referencesSampleByTimestamp(ExpressionNode expression, OutputSchema input, QueryModel source) throws SqlException {
        if (expression == null || ctx.isAggregate(expression)) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return ctx.bindColumnIndex(expression, input, source) == sampleByTimestampIndex(input);
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (referencesSampleByTimestamp(expression.operandAt(i), input, source)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A reference to the SAMPLE BY timestamp column of {@code input}, under the qualifier of its source where the input
     * has one. A qualifier keeps the quotes it was written with, a doubled quote included, so it goes between quotes as
     * it is; the name takes the protective quotes of {@link SqlUtil#protectColumnAlias} where it holds a dot.
     */
    ExpressionNode sampleByTimestamp(OutputSchema input, int position) {
        final int index = sampleByTimestampIndex(input);
        final CharSequence qualifier = input.getColumnQualifier(index);
        CharSequence name = SqlUtil.protectColumnAlias(ctx.characterStore, input.getColumnName(index));
        if (qualifier != null) {
            final CharacterStoreEntry token = ctx.characterStore.newEntry();
            token.put('"').put(qualifier).put("\".").put(name);
            name = token.toImmutable();
        }
        return ctx.bindingExpressions.next().ofColumn(name, position);
    }

    int sampleByTimestampIndex(OutputSchema input) {
        return input.getColumnIndexById(ctx.scope().sampleBy().timestampColumnId);
    }

    SqlException subsampleTimestampMissing(QueryModel source, LogicalPlan sourcePlan) {
        final ExpressionNode subsample = source.getSubsample();
        final SqlException exception = SqlException.$(SubsampleMethod.of(subsample.token) == SubsampleMethod.SDT ? subsample.position : source.getSubsamplePosition(),
                "SUBSAMPLE requires a designated timestamp column; ");
        return hasSubsampleSourceTimestamp(sourcePlan)
                ? exception.put("the SELECT list must include it unchanged")
                : exception.put("the query source has no designated timestamp");
    }

    /**
     * Validates the SUBSAMPLE method and its argument count, and returns the method.
     */
    SubsampleMethod validateSubsampleCall(ExpressionNode subsample) throws SqlException {
        final SubsampleMethod method = SubsampleMethod.of(subsample.token);
        if (method == null) {
            throw SqlException.$(subsample.position, "unknown subsample method: ").put(subsample.token)
                    .put(". Supported methods: lttb, m4, minmax, uniform, cadence, sdt");
        }
        switch (method) {
            case CADENCE -> {
                if (subsample.paramCount < 1 || subsample.paramCount > 2) {
                    throw SqlException.$(subsample.position, "cadence() requires 1 or 2 arguments: stride and optional seed");
                }
            }
            case UNIFORM -> {
                if (subsample.paramCount != 1) {
                    throw SqlException.$(subsample.position, "uniform() requires exactly 1 argument: target points");
                }
            }
            case EXTREMA, LTTB -> {
                if (subsample.paramCount < 2) {
                    throw SqlException.$(subsample.position, subsample.token).put("() requires at least 2 arguments: column and target points");
                }
                final boolean isLttb = method == SubsampleMethod.LTTB;
                final int maxArgs = isLttb ? 3 : 2;
                if (subsample.paramCount > maxArgs) {
                    throw SqlException.$(subsample.args.getQuick(maxArgs).position, subsample.token).put(isLttb
                            ? "() accepts at most 3 arguments: column, target points, and optional gap threshold"
                            : "() accepts exactly 2 arguments: column and target points");
                }
            }
            case SDT -> {
            }
        }
        return method;
    }

    void validateSubsampleSelectValue(ExpressionNode value, QueryModel model) throws SqlException {
        if (value.type == ExpressionNode.LITERAL) {
            final CharSequence protectedName = SqlUtil.protectColumnAlias(ctx.characterStore, value.token);
            for (int i = 0, n = model.getColumns().size(); i < n; i++) {
                final CharSequence name = ctx.selectName(model, i);
                if (Chars.equalsIgnoreCase(name, value.token) || Chars.equalsIgnoreCase(name, protectedName)) {
                    return;
                }
            }
        }
        subsampleValueIndex(value, ctx.emptySchema);
    }

    /**
     * The window function a SUBSAMPLE call binds as.
     */
    enum SubsampleMethod {
        CADENCE, EXTREMA, LTTB, SDT, UNIFORM;

        /**
         * The method the token names, or null when it names none.
         */
        static SubsampleMethod of(CharSequence token) {
            if (Chars.equalsIgnoreCase(token, "cadence")) {
                return CADENCE;
            }
            if (Chars.equalsIgnoreCase(token, "lttb")) {
                return LTTB;
            }
            if (Chars.equalsIgnoreCase(token, "m4") || Chars.equalsIgnoreCase(token, "minmax")) {
                return EXTREMA;
            }
            if (Chars.equalsIgnoreCase(token, "sdt")) {
                return SDT;
            }
            return Chars.equalsIgnoreCase(token, "uniform") ? UNIFORM : null;
        }

        /**
         * The method keeps rows by their position alone, rather than by the values of a column.
         */
        boolean isPositionOnly() {
            return this == CADENCE || this == UNIFORM;
        }
    }
}
